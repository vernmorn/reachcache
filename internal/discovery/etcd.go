// Package discovery implements service discovery backends for ReachCache.
package discovery

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

var (
	// ErrInvalidConfig reports invalid discovery configuration.
	ErrInvalidConfig = errors.New("discovery: invalid config")
	// ErrClosed reports operations on a closed resolver.
	ErrClosed = errors.New("discovery: resolver is closed")
)

const (
	keyPrefixBase = "/reachcache/v1/services/"
	memberPart    = "/members/"

	defaultDialTimeout = 5 * time.Second
	defaultLeaseTTL    = 15 * time.Second

	minBackoff = 100 * time.Millisecond
	maxBackoff = 5 * time.Second
)

// TLSConfig configures TLS for the etcd client.
type TLSConfig struct {
	CAFile     string
	CertFile   string
	KeyFile    string
	ServerName string
}

// EtcdConfig configures an Etcd resolver. Callers should use normalizeConfig
// (or NewEtcd) so defaults and validation are applied.
type EtcdConfig struct {
	Endpoints     []string
	DialTimeout   time.Duration
	TLS           *TLSConfig
	Username      string
	Password      string
	AllowInsecure bool
	LeaseTTL      time.Duration
	Logger        *slog.Logger
}

// etcdClient is the subset of *clientv3.Client used by Etcd, allowing the
// watch/lease state machines to be tested with a fake client.
type etcdClient interface {
	Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error)
	Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error)
	Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan
	Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error)
	Revoke(ctx context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error)
	KeepAlive(ctx context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error)
	Close() error
}

var _ etcdClient = (*clientv3.Client)(nil)

type registrationID struct {
	service string
	addr    string
}

type registration struct {
	cancel  context.CancelFunc
	done    chan struct{}
	leaseID atomic.Int64
}

// Etcd implements Resolver and Registrar backed by an etcd cluster.
type Etcd struct {
	cfg    EtcdConfig
	logger *slog.Logger
	cli    etcdClient

	closed    atomic.Bool
	closedCh  chan struct{}
	closeOnce sync.Once
	closeErr  error

	mu   sync.Mutex
	regs map[registrationID]*registration
}

// NewEtcd validates cfg, creates the etcd client and returns the resolver.
func NewEtcd(cfg EtcdConfig) (*Etcd, error) {
	normalized, tlsCfg, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   normalized.Endpoints,
		DialTimeout: normalized.DialTimeout,
		Username:    normalized.Username,
		Password:    normalized.Password,
		TLS:         tlsCfg,
	})
	if err != nil {
		return nil, fmt.Errorf("create etcd client: %w", err)
	}
	return newEtcd(normalized, cli), nil
}

func newEtcd(cfg EtcdConfig, cli etcdClient) *Etcd {
	return &Etcd{
		cfg:      cfg,
		logger:   cfg.Logger,
		cli:      cli,
		closedCh: make(chan struct{}),
		regs:     make(map[registrationID]*registration),
	}
}

func normalizeConfig(cfg EtcdConfig) (EtcdConfig, *tls.Config, error) {
	if len(cfg.Endpoints) == 0 {
		return cfg, nil, fmt.Errorf("%w: Endpoints are required", ErrInvalidConfig)
	}
	endpoints := make([]string, 0, len(cfg.Endpoints))
	for _, ep := range cfg.Endpoints {
		ep = strings.TrimSpace(ep)
		if ep == "" {
			return cfg, nil, fmt.Errorf("%w: endpoint must not be empty", ErrInvalidConfig)
		}
		endpoints = append(endpoints, ep)
	}
	cfg.Endpoints = endpoints

	if cfg.DialTimeout < 0 {
		return cfg, nil, fmt.Errorf("%w: DialTimeout must not be negative", ErrInvalidConfig)
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if cfg.LeaseTTL < 0 {
		return cfg, nil, fmt.Errorf("%w: LeaseTTL must not be negative", ErrInvalidConfig)
	}
	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = defaultLeaseTTL
	}
	if (cfg.Username == "") != (cfg.Password == "") {
		return cfg, nil, fmt.Errorf("%w: Username and Password must be provided together", ErrInvalidConfig)
	}
	if cfg.TLS == nil && !cfg.AllowInsecure {
		return cfg, nil, fmt.Errorf("%w: secure etcd requires TLS (set AllowInsecure for development)", ErrInvalidConfig)
	}

	var tlsCfg *tls.Config
	if cfg.TLS != nil {
		t := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: cfg.TLS.ServerName,
		}
		if cfg.TLS.CAFile != "" {
			pemBytes, err := os.ReadFile(cfg.TLS.CAFile)
			if err != nil {
				return cfg, nil, fmt.Errorf("%w: read etcd CA file: %v", ErrInvalidConfig, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return cfg, nil, fmt.Errorf("%w: parse etcd CA file: no valid certificates", ErrInvalidConfig)
			}
			t.RootCAs = pool
		}
		if (cfg.TLS.CertFile == "") != (cfg.TLS.KeyFile == "") {
			return cfg, nil, fmt.Errorf("%w: etcd CertFile and KeyFile must be provided together", ErrInvalidConfig)
		}
		if cfg.TLS.CertFile != "" {
			cert, err := tls.LoadX509KeyPair(cfg.TLS.CertFile, cfg.TLS.KeyFile)
			if err != nil {
				return cfg, nil, fmt.Errorf("%w: load etcd client certificate: %v", ErrInvalidConfig, err)
			}
			t.Certificates = []tls.Certificate{cert}
		}
		tlsCfg = t
	}

	if cfg.AllowInsecure && cfg.Logger != nil {
		cfg.Logger.Warn("discovery: insecure etcd mode enabled; plaintext etcd connection allowed")
	}
	return cfg, tlsCfg, nil
}

func validateService(service string) error {
	if service == "" || len(service) > 128 || strings.ContainsAny(service, "/\x00") {
		return fmt.Errorf("%w: invalid service name %q", ErrInvalidConfig, service)
	}
	return nil
}

// PrefixForService returns the etcd key prefix for a service's members. The
// trailing slash is required to avoid matching services with a shared prefix.
func PrefixForService(service string) string {
	return keyPrefixBase + service + memberPart
}

func memberKey(service, addr string) string {
	return PrefixForService(service) + addr
}

func (r *Etcd) ttlSeconds() int64 {
	sec := int64(math.Ceil(r.cfg.LeaseTTL.Seconds()))
	if sec < 1 {
		sec = 1
	}
	return sec
}

func (r *Etcd) logWarn(msg string, args ...any) {
	if r.logger != nil {
		r.logger.Warn(msg, args...)
	}
}

func nextBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > maxBackoff {
		return maxBackoff
	}
	return d
}

func sleepWithClosed(ctx context.Context, closedCh <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-closedCh:
		return false
	case <-timer.C:
		return true
	}
}

// Register creates a lease, publishes the member key and starts a keepalive
// goroutine that re-registers if the lease or keepalive stream is lost.
func (r *Etcd) Register(ctx context.Context, service, addr string) error {
	if err := validateService(service); err != nil {
		return err
	}
	if addr == "" {
		return fmt.Errorf("%w: addr is required", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r.closed.Load() {
		return ErrClosed
	}

	id := registrationID{service: service, addr: addr}

	// Replace an existing registration for the same id.
	r.mu.Lock()
	old := r.regs[id]
	if old != nil {
		delete(r.regs, id)
	}
	r.mu.Unlock()
	if old != nil {
		old.cancel()
		<-old.done
	}

	opCtx, cancel := context.WithTimeout(ctx, r.cfg.DialTimeout)
	lease, err := r.cli.Grant(opCtx, r.ttlSeconds())
	if err != nil {
		cancel()
		return fmt.Errorf("etcd grant lease: %w", err)
	}
	key := memberKey(service, addr)
	_, putErr := r.cli.Put(opCtx, key, addr, clientv3.WithLease(lease.ID))
	cancel()
	if putErr != nil {
		revCtx, revCancel := context.WithTimeout(context.Background(), r.cfg.DialTimeout)
		_, _ = r.cli.Revoke(revCtx, lease.ID)
		revCancel()
		return fmt.Errorf("etcd put member: %w", putErr)
	}

	regCtx, regCancel := context.WithCancel(context.Background())
	reg := &registration{cancel: regCancel, done: make(chan struct{})}
	reg.leaseID.Store(int64(lease.ID))

	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		regCancel()
		revCtx, revCancel := context.WithTimeout(context.Background(), r.cfg.DialTimeout)
		_, _ = r.cli.Revoke(revCtx, lease.ID)
		revCancel()
		return ErrClosed
	}
	r.regs[id] = reg
	r.mu.Unlock()

	go r.keepAlive(regCtx, id, reg)
	return nil
}

func (r *Etcd) keepAlive(ctx context.Context, id registrationID, reg *registration) {
	defer close(reg.done)
	backoff := minBackoff
	for {
		if ctx.Err() != nil || r.closed.Load() {
			return
		}
		ch, err := r.cli.KeepAlive(ctx, clientv3.LeaseID(reg.leaseID.Load()))
		if err != nil {
			if ctx.Err() != nil || r.closed.Load() {
				return
			}
			r.logWarn("discovery: etcd keepalive failed; re-registering",
				"service", id.service, "addr", id.addr, "error", err)
			if !r.reRegister(ctx, id, reg, &backoff) {
				return
			}
			continue
		}

		lost := false
		for !lost {
			select {
			case <-ctx.Done():
				return
			case <-r.closedCh:
				return
			case resp, ok := <-ch:
				if !ok || resp == nil {
					lost = true
				} else {
					backoff = minBackoff
				}
			}
		}
		if ctx.Err() != nil || r.closed.Load() {
			return
		}
		r.logWarn("discovery: etcd keepalive stream closed; re-registering",
			"service", id.service, "addr", id.addr)
		if !r.reRegister(ctx, id, reg, &backoff) {
			return
		}
	}
}

func (r *Etcd) reRegister(ctx context.Context, id registrationID, reg *registration, backoff *time.Duration) bool {
	key := memberKey(id.service, id.addr)
	for {
		if !sleepWithClosed(ctx, r.closedCh, *backoff) {
			return false
		}
		*backoff = nextBackoff(*backoff)
		if ctx.Err() != nil || r.closed.Load() {
			return false
		}
		opCtx, cancel := context.WithTimeout(ctx, r.cfg.DialTimeout)
		lease, err := r.cli.Grant(opCtx, r.ttlSeconds())
		if err == nil {
			_, err = r.cli.Put(opCtx, key, id.addr, clientv3.WithLease(lease.ID))
		}
		cancel()
		if err == nil {
			reg.leaseID.Store(int64(lease.ID))
			return true
		}
		if ctx.Err() != nil || r.closed.Load() {
			return false
		}
		r.logWarn("discovery: etcd re-register failed",
			"service", id.service, "addr", id.addr, "error", err)
	}
}

// Deregister stops the keepalive goroutine and revokes the lease using an
// independent short-timeout context. It is idempotent.
func (r *Etcd) Deregister(_ context.Context, service, addr string) error {
	if err := validateService(service); err != nil {
		return err
	}
	id := registrationID{service: service, addr: addr}

	r.mu.Lock()
	reg := r.regs[id]
	if reg != nil {
		delete(r.regs, id)
	}
	r.mu.Unlock()
	if reg == nil {
		return nil
	}

	reg.cancel()
	<-reg.done
	leaseID := clientv3.LeaseID(reg.leaseID.Load())
	if leaseID == 0 {
		return nil
	}
	opCtx, cancel := context.WithTimeout(context.Background(), r.cfg.DialTimeout)
	defer cancel()
	if _, err := r.cli.Revoke(opCtx, leaseID); err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return fmt.Errorf("etcd revoke lease: %w", err)
	}
	return nil
}

// Watch first fetches a full membership snapshot and then follows etcd watch
// events. If the watch stream fails, is compacted or closes, Watch retries
// with exponential backoff and performs a full resync. The returned channel
// stays open until ctx is canceled or Close is called.
func (r *Etcd) Watch(ctx context.Context, service string) (<-chan []string, error) {
	if err := validateService(service); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r.closed.Load() {
		return nil, ErrClosed
	}

	prefix := PrefixForService(service)
	opCtx, cancel := context.WithTimeout(ctx, r.cfg.DialTimeout)
	resp, err := r.cli.Get(opCtx, prefix, clientv3.WithPrefix())
	cancel()
	if err != nil {
		return nil, fmt.Errorf("etcd initial member get: %w", err)
	}

	set := kvsToSet(resp.Kvs, prefix)
	var rev int64
	if resp.Header != nil {
		rev = resp.Header.Revision
	}
	out := make(chan []string, 1)
	out <- sortedSnapshot(set)
	go r.watchLoop(ctx, service, prefix, set, rev, out)
	return out, nil
}

func kvsToSet(kvs []*mvccpb.KeyValue, prefix string) map[string]struct{} {
	set := make(map[string]struct{}, len(kvs))
	for _, kv := range kvs {
		if kv == nil {
			continue
		}
		addr := string(kv.Value)
		if addr == "" {
			addr = strings.TrimPrefix(string(kv.Key), prefix)
		}
		if addr != "" {
			set[addr] = struct{}{}
		}
	}
	return set
}

func sortedSnapshot(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for addr := range set {
		out = append(out, addr)
	}
	sort.Strings(out)
	return out
}

// sendLatest replaces any unread snapshot in the single-slot channel with the
// latest one so a slow consumer never blocks the watch loop.
func sendLatest(out chan []string, snap []string) {
	select {
	case <-out:
	default:
	}
	select {
	case out <- snap:
	default:
	}
}

func (r *Etcd) watchLoop(ctx context.Context, service, prefix string, set map[string]struct{}, rev int64, out chan []string) {
	defer close(out)
	backoff := minBackoff
	for {
		if ctx.Err() != nil || r.closed.Load() {
			return
		}
		attemptCtx, attemptCancel := context.WithCancel(ctx)
		wch := r.cli.Watch(attemptCtx, prefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1))
		lost := false
		for !lost {
			select {
			case <-ctx.Done():
				attemptCancel()
				return
			case <-r.closedCh:
				attemptCancel()
				return
			case resp, ok := <-wch:
				if !ok {
					attemptCancel()
					if ctx.Err() != nil || r.closed.Load() {
						return
					}
					lost = true
					continue
				}
				if err := resp.Err(); err != nil {
					attemptCancel()
					if ctx.Err() != nil || r.closed.Load() {
						return
					}
					r.logWarn("discovery: etcd watch error; resyncing",
						"service", service, "error", err)
					lost = true
					continue
				}
				if resp.Header != nil && resp.Header.Revision > rev {
					rev = resp.Header.Revision
				}
				if len(resp.Events) == 0 {
					continue
				}
				for _, ev := range resp.Events {
					if ev == nil || ev.Kv == nil {
						continue
					}
					switch ev.Type {
					case clientv3.EventTypePut:
						addr := string(ev.Kv.Value)
						if addr == "" {
							addr = strings.TrimPrefix(string(ev.Kv.Key), prefix)
						}
						if addr != "" {
							set[addr] = struct{}{}
						}
					case clientv3.EventTypeDelete:
						addr := strings.TrimPrefix(string(ev.Kv.Key), prefix)
						delete(set, addr)
					}
				}
				sendLatest(out, sortedSnapshot(set))
			}
		}
		attemptCancel()
		if ctx.Err() != nil || r.closed.Load() {
			return
		}

		// The watch was canceled, errored or closed: back off and resync with
		// a full Get before starting a watch at the new revision + 1.
		for {
			if !sleepWithClosed(ctx, r.closedCh, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			if ctx.Err() != nil || r.closed.Load() {
				return
			}
			opCtx, cancel := context.WithTimeout(ctx, r.cfg.DialTimeout)
			resp, err := r.cli.Get(opCtx, prefix, clientv3.WithPrefix())
			cancel()
			if err != nil {
				if ctx.Err() != nil || r.closed.Load() {
					return
				}
				r.logWarn("discovery: etcd resync failed", "service", service, "error", err)
				continue
			}
			set = kvsToSet(resp.Kvs, prefix)
			rev = 0
			if resp.Header != nil {
				rev = resp.Header.Revision
			}
			sendLatest(out, sortedSnapshot(set))
			backoff = minBackoff
			break
		}
	}
}

// Close cancels registrations and watchers, waits for registration goroutines
// and closes the etcd client. It is idempotent.
func (r *Etcd) Close() error {
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		close(r.closedCh)

		r.mu.Lock()
		regs := make([]*registration, 0, len(r.regs))
		for id, reg := range r.regs {
			delete(r.regs, id)
			regs = append(regs, reg)
		}
		r.mu.Unlock()
		for _, reg := range regs {
			reg.cancel()
		}
		for _, reg := range regs {
			<-reg.done
		}
		r.closeErr = r.cli.Close()
	})
	return r.closeErr
}
