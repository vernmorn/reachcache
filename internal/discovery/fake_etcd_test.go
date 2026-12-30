package discovery

import (
	"context"
	"sort"
	"strings"
	"sync"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type fakeEvent struct {
	rev int64
	typ mvccpb.Event_EventType
	key string
	val string
}

type fakeWatchReq struct {
	key    string
	prefix bool
	rev    int64
}

type fakeWatcher struct {
	key    string
	prefix bool
	ch     chan clientv3.WatchResponse
}

type fakeEtcd struct {
	mu sync.Mutex

	kv       map[string]string
	keyLease map[string]clientv3.LeaseID
	rev      int64
	events   []fakeEvent

	watchers    map[int]*fakeWatcher
	nextWatcher int

	leases     map[clientv3.LeaseID]bool
	lastLease  clientv3.LeaseID
	nextLease  clientv3.LeaseID
	keepAlives map[clientv3.LeaseID][]chan *clientv3.LeaseKeepAliveResponse

	closed  bool
	getCall int

	getErr     error
	grantHook  func(ctx context.Context, ttl int64) error
	putHook    func(ctx context.Context, key, val string) error
	revokeHook func(ctx context.Context, id clientv3.LeaseID) error

	watchReqs    []fakeWatchReq
	grants       int
	puts         int
	revokes      int
	keepAliveReq int
}

func newFakeEtcd() *fakeEtcd {
	return &fakeEtcd{
		kv:         make(map[string]string),
		keyLease:   make(map[string]clientv3.LeaseID),
		watchers:   make(map[int]*fakeWatcher),
		leases:     make(map[clientv3.LeaseID]bool),
		keepAlives: make(map[clientv3.LeaseID][]chan *clientv3.LeaseKeepAliveResponse),
		nextLease:  100,
	}
}

func (f *fakeEtcd) putKV(key, val string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.putLocked(key, val, 0)
}

func (f *fakeEtcd) putLocked(key, val string, lease clientv3.LeaseID) int64 {
	f.rev++
	f.kv[key] = val
	if lease != 0 {
		f.keyLease[key] = lease
	} else if f.lastLease != 0 {
		f.keyLease[key] = f.lastLease
	}
	f.events = append(f.events, fakeEvent{rev: f.rev, typ: clientv3.EventTypePut, key: key, val: val})
	f.notifyLocked(fakeEvent{rev: f.rev, typ: clientv3.EventTypePut, key: key, val: val})
	return f.rev
}

func (f *fakeEtcd) deleteKV(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteLocked(key)
}

func (f *fakeEtcd) deleteLocked(key string) {
	if _, ok := f.kv[key]; !ok {
		return
	}
	f.rev++
	delete(f.kv, key)
	delete(f.keyLease, key)
	ev := fakeEvent{rev: f.rev, typ: clientv3.EventTypeDelete, key: key}
	f.events = append(f.events, ev)
	f.notifyLocked(ev)
}

func (f *fakeEtcd) match(key string, w *fakeWatcher) bool {
	if w.prefix {
		return strings.HasPrefix(key, w.key)
	}
	return key == w.key
}

func (f *fakeEtcd) notifyLocked(ev fakeEvent) {
	for _, w := range f.watchers {
		if !f.match(ev.key, w) {
			continue
		}
		resp := clientv3.WatchResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: ev.rev},
			Events: []*clientv3.Event{{
				Type: ev.typ,
				Kv:   &mvccpb.KeyValue{Key: []byte(ev.key), Value: []byte(ev.val)},
			}},
		}
		select {
		case w.ch <- resp:
		default:
		}
	}
}

func (f *fakeEtcd) removeWatcherLocked(id int) {
	w, ok := f.watchers[id]
	if !ok {
		return
	}
	delete(f.watchers, id)
	close(w.ch)
}

// compactWatchers simulates a compacted watch: sends a canceled/compacted
// response and closes the watch channel.
func (f *fakeEtcd) compactWatchers() {
	f.mu.Lock()
	defer f.mu.Unlock()
	compactRev := f.rev
	if compactRev == 0 {
		compactRev = 1
	}
	for id, w := range f.watchers {
		select {
		case w.ch <- clientv3.WatchResponse{
			Header:          &etcdserverpb.ResponseHeader{Revision: f.rev},
			CompactRevision: compactRev,
			Canceled:        true,
		}:
		default:
		}
		delete(f.watchers, id)
		close(w.ch)
	}
}

// closeWatchers closes all active watch channels without an error response.
func (f *fakeEtcd) closeWatchers() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id := range f.watchers {
		f.removeWatcherLocked(id)
	}
}

func (f *fakeEtcd) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	op := clientv3.OpGet(key, opts...)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCall++
	if f.getErr != nil {
		return nil, f.getErr
	}
	keys := make([]string, 0, len(f.kv))
	for k := range f.kv {
		if op.IsOptsWithPrefix() {
			if strings.HasPrefix(k, key) {
				keys = append(keys, k)
			}
		} else if k == key {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	kvs := make([]*mvccpb.KeyValue, 0, len(keys))
	for _, k := range keys {
		kvs = append(kvs, &mvccpb.KeyValue{Key: []byte(k), Value: []byte(f.kv[k])})
	}
	return &clientv3.GetResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: f.rev},
		Kvs:    kvs,
	}, nil
}

func (f *fakeEtcd) Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	if f.putHook != nil {
		if err := f.putHook(ctx, key, val); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.puts++
	rev := f.putLocked(key, val, f.lastLease)
	return &clientv3.PutResponse{Header: &etcdserverpb.ResponseHeader{Revision: rev}}, nil
}

func (f *fakeEtcd) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	op := clientv3.OpWatch(key, opts...)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.watchReqs = append(f.watchReqs, fakeWatchReq{key: key, prefix: op.IsOptsWithPrefix(), rev: op.Rev()})
	ch := make(chan clientv3.WatchResponse, 256)
	if f.closed {
		close(ch)
		return ch
	}
	id := f.nextWatcher
	f.nextWatcher++
	w := &fakeWatcher{key: key, prefix: op.IsOptsWithPrefix(), ch: ch}
	f.watchers[id] = w

	// Replay history at or after the requested revision.
	for _, ev := range f.events {
		if op.Rev() > 0 && ev.rev < op.Rev() {
			continue
		}
		if !f.match(ev.key, w) {
			continue
		}
		ch <- clientv3.WatchResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: ev.rev},
			Events: []*clientv3.Event{{
				Type: ev.typ,
				Kv:   &mvccpb.KeyValue{Key: []byte(ev.key), Value: []byte(ev.val)},
			}},
		}
	}
	go func() {
		<-ctx.Done()
		f.mu.Lock()
		f.removeWatcherLocked(id)
		f.mu.Unlock()
	}()
	return ch
}

func (f *fakeEtcd) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	if f.grantHook != nil {
		if err := f.grantHook(ctx, ttl); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.grants++
	f.nextLease++
	id := f.nextLease
	f.leases[id] = true
	f.lastLease = id
	return &clientv3.LeaseGrantResponse{
		ResponseHeader: &etcdserverpb.ResponseHeader{Revision: f.rev},
		ID:             id,
		TTL:            ttl,
	}, nil
}

func (f *fakeEtcd) Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	if f.revokeHook != nil {
		if err := f.revokeHook(ctx, id); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokes++
	if !f.leases[id] {
		return nil, rpctypes.ErrLeaseNotFound
	}
	delete(f.leases, id)
	keys := make([]string, 0)
	for k, lid := range f.keyLease {
		if lid == id {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		f.deleteLocked(k)
	}
	for _, ch := range f.keepAlives[id] {
		close(ch)
	}
	delete(f.keepAlives, id)
	return &clientv3.LeaseRevokeResponse{Header: &etcdserverpb.ResponseHeader{Revision: f.rev}}, nil
}

func (f *fakeEtcd) KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keepAliveReq++
	ch := make(chan *clientv3.LeaseKeepAliveResponse, 8)
	if !f.leases[id] {
		close(ch)
		return ch, nil
	}
	f.keepAlives[id] = append(f.keepAlives[id], ch)
	return ch, nil
}

// failKeepAlive simulates lease loss: closes the keepalive stream and removes
// the lease and its keys (as etcd would after TTL expiry).
func (f *fakeEtcd) failKeepAlive(id clientv3.LeaseID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.leases, id)
	for _, ch := range f.keepAlives[id] {
		close(ch)
	}
	delete(f.keepAlives, id)
	keys := make([]string, 0)
	for k, lid := range f.keyLease {
		if lid == id {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		f.deleteLocked(k)
	}
}

func (f *fakeEtcd) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	for id := range f.watchers {
		f.removeWatcherLocked(id)
	}
	for id, chans := range f.keepAlives {
		for _, ch := range chans {
			close(ch)
		}
		delete(f.keepAlives, id)
	}
	return nil
}

func (f *fakeEtcd) leaseForKey(key string) clientv3.LeaseID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keyLease[key]
}

func (f *fakeEtcd) kvValue(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.kv[key]
	return v, ok
}

func (f *fakeEtcd) counts() (get, watch, grant, put, revoke, keepAlive int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getCall, len(f.watchReqs), f.grants, f.puts, f.revokes, f.keepAliveReq
}

func (f *fakeEtcd) watchRequests() []fakeWatchReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeWatchReq, len(f.watchReqs))
	copy(out, f.watchReqs)
	return out
}

func (f *fakeEtcd) currentRev() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rev
}

var _ etcdClient = (*fakeEtcd)(nil)
