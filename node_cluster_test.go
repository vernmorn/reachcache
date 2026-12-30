package reachcache

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
)

func TestNodeConfigValidation(t *testing.T) {
	addr := "127.0.0.1:18001"
	base := func() NodeConfig {
		return NodeConfig{
			ServiceName:   "svc",
			ListenAddr:    addr,
			AdvertiseAddr: addr,
			Discovery:     newTestResolver(),
			AllowInsecure: true,
		}
	}

	cases := []struct {
		name   string
		mutate func(*NodeConfig)
	}{
		{"empty service", func(c *NodeConfig) { c.ServiceName = "" }},
		{"bad service", func(c *NodeConfig) { c.ServiceName = "a/b" }},
		{"empty listen", func(c *NodeConfig) { c.ListenAddr = "" }},
		{"listen no port", func(c *NodeConfig) { c.ListenAddr = "localhost" }},
		{"advertise no port", func(c *NodeConfig) { c.AdvertiseAddr = "127.0.0.1" }},
		{"advertise empty host", func(c *NodeConfig) { c.AdvertiseAddr = ":1234" }},
		{"advertise bad port", func(c *NodeConfig) { c.AdvertiseAddr = "127.0.0.1:70000" }},
		{"nil discovery", func(c *NodeConfig) { c.Discovery = nil }},
		{"insecure default rejected", func(c *NodeConfig) { c.AllowInsecure = false }},
		{"tls without token", func(c *NodeConfig) {
			c.AllowInsecure = false
			c.TLS = &TLSConfig{CertFile: "c", KeyFile: "k"}
		}},
		{"token without tls", func(c *NodeConfig) {
			c.AllowInsecure = false
			c.AuthToken = "token"
		}},
		{"tls missing files", func(c *NodeConfig) { c.TLS = &TLSConfig{} }},
		{"negative max message", func(c *NodeConfig) { c.MaxMessageBytes = -1 }},
		{"negative rpc timeout", func(c *NodeConfig) { c.RPCTimeout = -time.Second }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(&cfg)
			n, err := NewNode(cfg)
			if err == nil || !errors.Is(err, ErrInvalidConfig) {
				if n != nil {
					closeNodeQuietly(n)
				}
				t.Fatalf("NewNode = (%v, %v), want ErrInvalidConfig", n, err)
			}
		})
	}

	t.Run("missing cert files", func(t *testing.T) {
		cfg := base()
		cfg.AllowInsecure = false
		cfg.AuthToken = "token"
		cfg.TLS = &TLSConfig{CertFile: "does-not-exist.crt", KeyFile: "does-not-exist.key"}
		if _, err := NewNode(cfg); err == nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("NewNode with missing cert = %v, want ErrInvalidConfig", err)
		}
	})

	t.Run("valid insecure", func(t *testing.T) {
		cfg := base()
		n, err := NewNode(cfg)
		if err != nil {
			t.Fatalf("NewNode: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := n.Close(ctx); err != nil {
			t.Fatalf("Close before Start: %v", err)
		}
	})
}

func TestNodeOwnerOnlyRoutingTwoNodes(t *testing.T) {
	var loads [2]atomic.Int32
	nodes := startCluster(t, 2, func(i int) GroupConfig {
		idx := i
		return GroupConfig{
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				loads[idx].Add(1)
				return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
			}),
		}
	})
	a, b := nodes[0], nodes[1]
	ctx := context.Background()

	keyB := findKeyForNode(t, a.node, b.addr, "b")
	wantB := fmt.Sprintf("node-1:%s", keyB)

	v, err := a.group.Get(ctx, keyB)
	if err != nil || v.String() != wantB {
		t.Fatalf("A.Get(key owned by B) = (%q, %v), want %q", v.String(), err, wantB)
	}
	if loads[0].Load() != 0 || loads[1].Load() != 1 {
		t.Fatalf("loads = [%d %d], want [0 1]", loads[0].Load(), loads[1].Load())
	}
	if a.group.Stats().Entries != 0 || b.group.Stats().Entries != 1 {
		t.Fatalf("entries A=%d B=%d, want A=0 B=1 (owner-only)", a.group.Stats().Entries, b.group.Stats().Entries)
	}
	as := a.group.Stats()
	if as.Forwards != 1 || as.ForwardErrors != 0 || as.Hits != 0 || as.Misses != 0 {
		t.Fatalf("A stats after forward = %+v", as)
	}
	bs := b.group.Stats()
	if bs.Misses != 1 || bs.Loads != 1 || bs.Hits != 0 {
		t.Fatalf("B stats after owner load = %+v", bs)
	}

	// Second read still forwards (no local replica) and hits B's cache.
	if v, err := a.group.Get(ctx, keyB); err != nil || v.String() != wantB {
		t.Fatalf("second A.Get = (%q, %v)", v.String(), err)
	}
	if a.group.Stats().Forwards != 2 || loads[1].Load() != 1 || b.group.Stats().Hits != 1 {
		t.Fatalf("second forwarded read stats: A=%+v B=%+v loads=%d", a.group.Stats(), b.group.Stats(), loads[1].Load())
	}

	// Owner-local read hits without forwarding.
	if v, err := b.group.Get(ctx, keyB); err != nil || v.String() != wantB {
		t.Fatalf("B.Get local = (%q, %v)", v.String(), err)
	}
	if b.group.Stats().Hits != 2 || a.group.Stats().Forwards != 2 {
		t.Fatalf("owner local read stats: A=%+v B=%+v", a.group.Stats(), b.group.Stats())
	}

	// Set through non-owner is forwarded to the owner only.
	if err := a.group.Set(ctx, keyB, []byte("manual")); err != nil {
		t.Fatalf("A.Set forwarded: %v", err)
	}
	if a.group.Stats().Forwards != 3 || a.group.Stats().Entries != 0 {
		t.Fatalf("A stats after forwarded Set = %+v", a.group.Stats())
	}
	v, err = b.group.Get(ctx, keyB)
	if err != nil || v.String() != "manual" {
		t.Fatalf("B.Get after A.Set = (%q, %v), want manual", v.String(), err)
	}

	// Delete through non-owner removes from owner; next owner Get reloads.
	if err := a.group.Delete(ctx, keyB); err != nil {
		t.Fatalf("A.Delete forwarded: %v", err)
	}
	if a.group.Stats().Forwards != 4 {
		t.Fatalf("A forwards after Delete = %d, want 4", a.group.Stats().Forwards)
	}
	v, err = b.group.Get(ctx, keyB)
	if err != nil || v.String() != wantB {
		t.Fatalf("B.Get after Delete = (%q, %v), want reloaded %q", v.String(), err, wantB)
	}
	if loads[1].Load() != 2 {
		t.Fatalf("B loads = %d, want 2", loads[1].Load())
	}

	// Symmetric: B forwards a key owned by A.
	keyA := findKeyForNode(t, b.node, a.addr, "a")
	wantA := fmt.Sprintf("node-0:%s", keyA)
	v, err = b.group.Get(ctx, keyA)
	if err != nil || v.String() != wantA {
		t.Fatalf("B.Get(key owned by A) = (%q, %v), want %q", v.String(), err, wantA)
	}
	if loads[0].Load() != 1 || b.group.Stats().Forwards != 1 || b.group.Stats().Entries != 1 {
		t.Fatalf("symmetric routing: loads=%d B=%+v", loads[0].Load(), b.group.Stats())
	}
}

func TestNodeThreeNodeOwnerOnlyNoRecursion(t *testing.T) {
	const count = 3
	var loads [count]atomic.Int32
	nodes := startCluster(t, count, func(i int) GroupConfig {
		idx := i
		return GroupConfig{
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				loads[idx].Add(1)
				return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
			}),
		}
	})
	addrs := make([]string, count)
	for i, n := range nodes {
		addrs[i] = n.addr
	}

	const keys = 60
	expectedLoads := make([]int, count)
	expectedEntries := make([]int, count)
	expectedForwards := make([]int, count)
	ctx := context.Background()

	for i := 0; i < keys; i++ {
		key := fmt.Sprintf("k-%d", i)
		ownerAddr, ok := nodes[0].node.ownerFor(key)
		if !ok {
			t.Fatalf("ownerFor(%q) not found", key)
		}
		ownerIdx := indexOfAddr(ownerAddr, addrs)
		if ownerIdx < 0 {
			t.Fatalf("owner %q not in cluster", ownerAddr)
		}
		callerIdx := (ownerIdx + 1) % count
		v, err := nodes[callerIdx].group.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get(%q) via node %d: %v", key, callerIdx, err)
		}
		want := fmt.Sprintf("node-%d:%s", ownerIdx, key)
		if v.String() != want {
			t.Fatalf("Get(%q) via node %d = %q, want %q", key, callerIdx, v.String(), want)
		}
		expectedLoads[ownerIdx]++
		expectedEntries[ownerIdx]++
		expectedForwards[callerIdx]++
	}

	for i, n := range nodes {
		st := n.group.Stats()
		if int(loads[i].Load()) != expectedLoads[i] {
			t.Errorf("node %d loads = %d, want %d", i, loads[i].Load(), expectedLoads[i])
		}
		if st.Entries != expectedEntries[i] {
			t.Errorf("node %d entries = %d, want %d (only owner stores)", i, st.Entries, expectedEntries[i])
		}
		if int(st.Forwards) != expectedForwards[i] {
			t.Errorf("node %d forwards = %d, want %d (owner must not re-forward)", i, st.Forwards, expectedForwards[i])
		}
		if st.ForwardErrors != 0 {
			t.Errorf("node %d forward errors = %d", i, st.ForwardErrors)
		}
	}
}

func TestNodeSelfAlwaysInRing(t *testing.T) {
	addr := freeAddr(t)
	other := "10.0.0.9:9999" // not running; only used to inspect ring membership
	res := newTestResolver() // empty membership snapshot
	var loads atomic.Int32
	n, _ := mustStartNode(t, insecureNodeConfig(addr, res), GroupConfig{
		Name: "items", MaxBytes: 1 << 20,
		Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
			loads.Add(1)
			return []byte("self:" + key), nil
		}),
	})

	if owner, ok := n.ownerFor("k"); !ok || owner != addr {
		t.Fatalf("ownerFor with empty resolver = (%q, %v), want self %q", owner, ok, addr)
	}

	res.SetMembers(other)
	waitFor(t, func() bool {
		for i := 0; i < 200; i++ {
			if owner, _ := n.ownerFor(fmt.Sprintf("probe-%d", i)); owner == other {
				return true
			}
		}
		return false
	}, "ring to include other member")

	counts := map[string]int{}
	for i := 0; i < 200; i++ {
		owner, ok := n.ownerFor(fmt.Sprintf("probe-%d", i))
		if !ok {
			t.Fatalf("ownerFor probe-%d missing", i)
		}
		counts[owner]++
	}
	if counts[addr] == 0 || counts[other] == 0 {
		t.Fatalf("ring owners = %v, want both self and other", counts)
	}

	// A key owned by self is served locally even while the ring has another (dead) member.
	var selfKey string
	for i := 0; i < 10000; i++ {
		k := fmt.Sprintf("self-key-%d", i)
		if owner, _ := n.ownerFor(k); owner == addr {
			selfKey = k
			break
		}
	}
	if selfKey == "" {
		t.Fatal("could not find key owned by self")
	}
	g := n.groups["items"]
	v, err := g.Get(context.Background(), selfKey)
	if err != nil || v.String() != "self:"+selfKey {
		t.Fatalf("self-owned Get = (%q, %v)", v.String(), err)
	}
	if g.Stats().Forwards != 0 || loads.Load() != 1 {
		t.Fatalf("self-owned Get stats=%+v loads=%d", g.Stats(), loads.Load())
	}
}

func TestNodeErrorMappingIntegration(t *testing.T) {
	var loads [2]atomic.Int32
	nodes := startCluster(t, 2, func(i int) GroupConfig {
		idx := i
		return GroupConfig{
			MaxBytes: 64,
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				loads[idx].Add(1)
				switch {
				case strings.HasPrefix(key, "miss-"), strings.HasPrefix(key, "expired-"):
					return nil, ErrNotFound
				case strings.HasPrefix(key, "fail-"):
					return nil, errors.New("secret internal detail")
				default:
					return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
				}
			}),
		}
	})
	a, b := nodes[0], nodes[1]
	ctx := context.Background()

	missKey := findKeyForNode(t, a.node, b.addr, "miss")
	_, err := a.group.Get(ctx, missKey)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("remote ErrNotFound = %v, want ErrNotFound", err)
	}
	var pe *PeerError
	if !errors.As(err, &pe) || pe.Code != codes.NotFound {
		t.Fatalf("remote ErrNotFound PeerError = %#v", err)
	}

	failKey := findKeyForNode(t, a.node, b.addr, "fail")
	_, err = a.group.Get(ctx, failKey)
	if err == nil || !errors.As(err, &pe) || pe.Code != codes.Internal {
		t.Fatalf("remote getter failure = %v, want PeerError Internal", err)
	}
	if strings.Contains(err.Error(), "secret internal detail") {
		t.Fatalf("internal getter detail leaked to caller: %v", err)
	}

	okKey := findKeyForNode(t, a.node, b.addr, "ok")
	if err := a.group.Set(ctx, okKey, make([]byte, 100)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("remote value too large = %v, want ErrValueTooLarge", err)
	}
	if err := a.group.Set(ctx, okKey, []byte("small")); err != nil {
		t.Fatalf("small Set via owner: %v", err)
	}

	expiredKey := findKeyForNode(t, a.node, b.addr, "expired")
	if err := a.group.SetWithTTL(ctx, expiredKey, []byte("temp"), 25*time.Millisecond); err != nil {
		t.Fatalf("SetWithTTL forwarded: %v", err)
	}
	if v, err := a.group.Get(ctx, expiredKey); err != nil || v.String() != "temp" {
		t.Fatalf("Get before expiry = (%q, %v)", v.String(), err)
	}
	<-time.After(70 * time.Millisecond)
	if _, err := a.group.Get(ctx, expiredKey); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after forwarded TTL = %v, want ErrNotFound", err)
	}
	if b.group.Stats().Expirations == 0 {
		t.Fatal("owner did not record expiration")
	}

	// Local validation rejects before any forwarding.
	before := a.group.Stats().Forwards
	if err := a.group.SetWithTTL(ctx, okKey, []byte("x"), -time.Second); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("negative ttl = %v, want ErrInvalidTTL", err)
	}
	if a.group.Stats().Forwards != before {
		t.Fatal("negative ttl was forwarded")
	}
}

func TestNodeGroupNotFoundAndMessageLimit(t *testing.T) {
	t.Run("group not found", func(t *testing.T) {
		addrA, addrB := freeAddr(t), freeAddr(t)
		resA := newTestResolver(addrA, addrB)
		resB := newTestResolver(addrA, addrB)
		nodeA, _ := mustStartNode(t, insecureNodeConfig(addrA, resA), GroupConfig{
			Name: "only-on-a", MaxBytes: 1 << 20,
			Getter: GetterFunc(func(context.Context, string) ([]byte, error) { return []byte("a"), nil }),
		})
		nodeB, _ := mustStartNode(t, insecureNodeConfig(addrB, resB))
		_ = nodeB
		g := nodeA.groups["only-on-a"]
		key := findKeyForNode(t, nodeA, addrB, "nogroup")
		_, err := g.Get(context.Background(), key)
		if !errors.Is(err, ErrGroupNotFound) {
			t.Fatalf("Get missing remote group = %v, want ErrGroupNotFound", err)
		}
		var pe *PeerError
		if !errors.As(err, &pe) || pe.Code != codes.NotFound {
			t.Fatalf("PeerError = %#v", err)
		}
	})

	t.Run("message too large", func(t *testing.T) {
		addrA, addrB := freeAddr(t), freeAddr(t)
		resA := newTestResolver(addrA, addrB)
		resB := newTestResolver(addrA, addrB)
		mk := func(addr string, res *testResolver, name string) *Node {
			cfg := insecureNodeConfig(addr, res)
			cfg.MaxMessageBytes = 256
			n, _ := mustStartNode(t, cfg, GroupConfig{
				Name: name, MaxBytes: 1 << 20,
				Getter: GetterFunc(func(context.Context, string) ([]byte, error) { return []byte("v"), nil }),
			})
			return n
		}
		nodeA := mk(addrA, resA, "items")
		nodeB := mk(addrB, resB, "items")
		_ = nodeB
		g := nodeA.groups["items"]
		key := findKeyForNode(t, nodeA, addrB, "big")
		err := g.Set(context.Background(), key, make([]byte, 1024))
		if !errors.Is(err, ErrValueTooLarge) {
			t.Fatalf("oversize message Set = %v, want ErrValueTooLarge", err)
		}
		var pe *PeerError
		if errors.As(err, &pe) && pe.Code != codes.ResourceExhausted {
			t.Fatalf("PeerError code = %s, want ResourceExhausted", pe.Code)
		}
	})
}

func TestNodeTopologyChange(t *testing.T) {
	var loads [2]atomic.Int32
	nodes := startCluster(t, 2, func(i int) GroupConfig {
		idx := i
		return GroupConfig{
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				loads[idx].Add(1)
				return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
			}),
		}
	})
	a, b := nodes[0], nodes[1]
	ctx := context.Background()

	key := findKeyForNode(t, a.node, b.addr, "topo")
	v, err := a.group.Get(ctx, key)
	if err != nil || v.String() != fmt.Sprintf("node-1:%s", key) {
		t.Fatalf("initial Get = (%q, %v)", v.String(), err)
	}
	if loads[1].Load() != 1 {
		t.Fatalf("B loads = %d, want 1", loads[1].Load())
	}

	// A learns that B left; A must become the owner and serve locally.
	a.resolver.SetMembers(a.addr)
	waitFor(t, func() bool {
		owner, ok := a.node.ownerFor(key)
		return ok && owner == a.addr
	}, "A ring to make A owner")

	v, err = a.group.Get(ctx, key)
	if err != nil || v.String() != fmt.Sprintf("node-0:%s", key) {
		t.Fatalf("Get after topology change = (%q, %v)", v.String(), err)
	}
	if loads[0].Load() != 1 || loads[1].Load() != 1 {
		t.Fatalf("loads after topology change = [%d %d]", loads[0].Load(), loads[1].Load())
	}
	if a.group.Stats().Entries != 1 || a.group.Stats().Forwards != 1 {
		t.Fatalf("A stats after topology change = %+v", a.group.Stats())
	}
}

func TestNodeDiscoveryReconnectAfterChannelClose(t *testing.T) {
	addrA, addrB := freeAddr(t), freeAddr(t)
	resA := newTestResolver(addrA) // initially only knows itself
	resB := newTestResolver(addrA, addrB)
	getter := func(idx int) GetterFunc {
		return func(_ context.Context, key string) ([]byte, error) {
			return []byte(fmt.Sprintf("node-%d:%s", idx, key)), nil
		}
	}
	nodeA, _ := mustStartNode(t, insecureNodeConfig(addrA, resA), GroupConfig{
		Name: "items", MaxBytes: 1 << 20, Getter: getter(0),
	})
	nodeB, _ := mustStartNode(t, insecureNodeConfig(addrB, resB), GroupConfig{
		Name: "items", MaxBytes: 1 << 20, Getter: getter(1),
	})
	_ = nodeB
	key := findKeyForNode(t, nodeB, addrB, "reconnect")

	// Simulate a lost snapshot channel and a membership update while A reconnects.
	resA.closeWatchers()
	resA.SetMembers(addrA, addrB)
	waitFor(t, func() bool {
		owner, ok := nodeA.ownerFor(key)
		return ok && owner == addrB
	}, "A discovery loop to reconnect and apply new snapshot")

	watch, _, _, _ := resA.counts()
	if watch < 2 {
		t.Fatalf("Watch calls = %d, want >= 2 after channel close", watch)
	}

	g := nodeA.groups["items"]
	v, err := g.Get(context.Background(), key)
	if err != nil || v.String() != fmt.Sprintf("node-1:%s", key) {
		t.Fatalf("Get after reconnect = (%q, %v)", v.String(), err)
	}
}
