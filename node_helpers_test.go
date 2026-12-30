package reachcache

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

type testSub struct {
	ch   chan []string
	once sync.Once
}

func (s *testSub) close() { s.once.Do(func() { close(s.ch) }) }

// testResolver is an in-memory Resolver+Registrar for Node integration tests.
type testResolver struct {
	mu      sync.Mutex
	members []string
	subs    map[*testSub]struct{}
	closed  bool

	watchCalls      int
	watchFailures   int
	closeCalls      int
	registerCalls   int
	deregisterCalls int
	registerErr     error
}

func newTestResolver(members ...string) *testResolver {
	return &testResolver{
		members: append([]string(nil), members...),
		subs:    make(map[*testSub]struct{}),
	}
}

func (r *testResolver) Watch(ctx context.Context, _ string) (<-chan []string, error) {
	r.mu.Lock()
	r.watchCalls++
	if r.closed {
		r.mu.Unlock()
		return nil, errors.New("test resolver closed")
	}
	if r.watchFailures > 0 {
		r.watchFailures--
		r.mu.Unlock()
		return nil, errors.New("test watch failure")
	}
	ch := make(chan []string, 16)
	ch <- append([]string(nil), r.members...)
	sub := &testSub{ch: ch}
	r.subs[sub] = struct{}{}
	r.mu.Unlock()

	go func() {
		<-ctx.Done()
		r.mu.Lock()
		if _, ok := r.subs[sub]; ok {
			delete(r.subs, sub)
			sub.close()
		}
		r.mu.Unlock()
	}()
	return ch, nil
}

func (r *testResolver) SetMembers(members ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.members = append([]string(nil), members...)
	for sub := range r.subs {
		select {
		case sub.ch <- append([]string(nil), members...):
		default:
		}
	}
}

// closeWatchers simulates a lost watch channel without closing the resolver.
func (r *testResolver) closeWatchers() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for sub := range r.subs {
		delete(r.subs, sub)
		sub.close()
	}
}

func (r *testResolver) Register(context.Context, string, string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registerCalls++
	if r.registerErr != nil {
		return r.registerErr
	}
	return nil
}

func (r *testResolver) Deregister(context.Context, string, string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deregisterCalls++
	return nil
}

func (r *testResolver) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeCalls++
	if r.closed {
		return nil
	}
	r.closed = true
	for sub := range r.subs {
		delete(r.subs, sub)
		sub.close()
	}
	return nil
}

func (r *testResolver) counts() (watch, register, deregister, close int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.watchCalls, r.registerCalls, r.deregisterCalls, r.closeCalls
}

func closeNodeQuietly(n *Node) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = n.Close(ctx)
}

func mustStartNode(t *testing.T, cfg NodeConfig, groups ...GroupConfig) (*Node, []*Group) {
	t.Helper()
	n, err := NewNode(cfg)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	gs := make([]*Group, len(groups))
	for i, gc := range groups {
		g, err := n.NewGroup(gc)
		if err != nil {
			closeNodeQuietly(n)
			t.Fatalf("NewGroup: %v", err)
		}
		gs[i] = g
	}
	startCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := n.Start(startCtx); err != nil {
		closeNodeQuietly(n)
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { closeNodeQuietly(n) })
	return n, gs
}

func insecureNodeConfig(addr string, res Resolver) NodeConfig {
	return NodeConfig{
		ServiceName:   "test-svc",
		ListenAddr:    addr,
		AdvertiseAddr: addr,
		Discovery:     res,
		AllowInsecure: true,
		RPCTimeout:    2 * time.Second,
	}
}

type clusterNode struct {
	node     *Node
	group    *Group
	resolver *testResolver
	addr     string
}

func startCluster(t *testing.T, count int, cfgFn func(i int) GroupConfig) []*clusterNode {
	t.Helper()
	addrs := make([]string, count)
	for i := range addrs {
		addrs[i] = freeAddr(t)
	}
	nodes := make([]*clusterNode, count)
	for i := 0; i < count; i++ {
		res := newTestResolver(addrs...)
		cfg := cfgFn(i)
		if cfg.Name == "" {
			cfg.Name = "items"
		}
		if cfg.MaxBytes == 0 {
			cfg.MaxBytes = 1 << 20
		}
		n, gs := mustStartNode(t, insecureNodeConfig(addrs[i], res), cfg)
		nodes[i] = &clusterNode{node: n, group: gs[0], resolver: res, addr: addrs[i]}
	}
	return nodes
}

func findKeyForNode(t *testing.T, n *Node, addr, prefix string) string {
	t.Helper()
	for i := 0; i < 100000; i++ {
		key := fmt.Sprintf("%s-%d", prefix, i)
		if owner, ok := n.ownerFor(key); ok && owner == addr {
			return key
		}
	}
	t.Fatalf("no key owned by %s with prefix %q", addr, prefix)
	return ""
}

func indexOfAddr(addr string, addrs []string) int {
	for i, a := range addrs {
		if a == addr {
			return i
		}
	}
	return -1
}
