package reachcache

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func recvStrings(t *testing.T, ch <-chan []string) []string {
	t.Helper()
	select {
	case snap, ok := <-ch:
		if !ok {
			t.Fatal("snapshot channel closed unexpectedly")
		}
		return snap
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for snapshot")
		return nil
	}
}

func TestStaticResolver(t *testing.T) {
	res := NewStaticResolver("b", "a", "a", "")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, err := res.Watch(ctx, "svc")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	got := recvStrings(t, ch)
	if !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("initial snapshot = %v, want [a b]", got)
	}
	got[0] = "mutated"
	ch2, err := res.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if snap := recvStrings(t, ch2); !reflect.DeepEqual(snap, []string{"a", "b"}) {
		t.Fatalf("mutating received snapshot affected resolver: %v", snap)
	}

	// Slow consumer sees only the latest pending snapshot (latest-wins).
	res.SetMembers([]string{"m1"})
	res.SetMembers([]string{"m2"})
	res.SetMembers([]string{"m3"})
	if snap := recvStrings(t, ch); !reflect.DeepEqual(snap, []string{"m3"}) {
		t.Fatalf("slow consumer got %v, want [m3]", snap)
	}
	select {
	case snap := <-ch:
		t.Fatalf("slow consumer received extra stale snapshot %v", snap)
	case <-time.After(30 * time.Millisecond):
	}
	res.SetMembers([]string{"m4"})
	if snap := recvStrings(t, ch); !reflect.DeepEqual(snap, []string{"m4"}) {
		t.Fatalf("snapshot after next update = %v, want [m4]", snap)
	}
	if snap := recvStrings(t, ch2); !reflect.DeepEqual(snap, []string{"m4"}) {
		t.Fatalf("second watcher snapshot = %v, want [m4]", snap)
	}

	// Context cancellation closes the watcher channel.
	cancelCtx, cancelWatcher := context.WithCancel(context.Background())
	ch3, err := res.Watch(cancelCtx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	_ = recvStrings(t, ch3)
	cancelWatcher()
	waitFor(t, func() bool {
		select {
		case _, ok := <-ch3:
			return !ok
		default:
			return false
		}
	}, "static watch channel close after cancel")

	// Close closes remaining watchers and is idempotent.
	if err := res.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("watcher received value after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watcher channel not closed after Close")
	}
	if err := res.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := res.Watch(context.Background(), "svc"); err == nil {
		t.Fatal("Watch after Close succeeded")
	}
	res.SetMembers([]string{"x"}) // must not panic or notify
}

func TestStaticResolverWithNode(t *testing.T) {
	addrA, addrB := freeAddr(t), freeAddr(t)
	resA := NewStaticResolver(addrA, addrB)
	resB := NewStaticResolver(addrA, addrB)
	var loads [2]atomic.Int32
	mkGetter := func(i int) GetterFunc {
		return func(_ context.Context, key string) ([]byte, error) {
			loads[i].Add(1)
			return []byte(fmt.Sprintf("node-%d:%s", i, key)), nil
		}
	}
	nodeA, _ := mustStartNode(t, insecureNodeConfig(addrA, resA), GroupConfig{
		Name: "items", MaxBytes: 1 << 20, Getter: mkGetter(0),
	})
	_, _ = mustStartNode(t, insecureNodeConfig(addrB, resB), GroupConfig{
		Name: "items", MaxBytes: 1 << 20, Getter: mkGetter(1),
	})
	gA := nodeA.groups["items"]
	key := findKeyForNode(t, nodeA, addrB, "static")
	v, err := gA.Get(context.Background(), key)
	if err != nil || v.String() != fmt.Sprintf("node-1:%s", key) {
		t.Fatalf("Get via static cluster = (%q, %v)", v.String(), err)
	}

	// Update topology through the public StaticResolver.
	resA.SetMembers([]string{addrA})
	waitFor(t, func() bool {
		owner, ok := nodeA.ownerFor(key)
		return ok && owner == addrA
	}, "node A ring to drop B")
	v, err = gA.Get(context.Background(), key)
	if err != nil || v.String() != fmt.Sprintf("node-0:%s", key) {
		t.Fatalf("Get after topology change = (%q, %v)", v.String(), err)
	}
}

func TestEtcdResolverConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  EtcdResolverConfig
	}{
		{"no endpoints", EtcdResolverConfig{AllowInsecure: true}},
		{"plaintext not allowed", EtcdResolverConfig{Endpoints: []string{"127.0.0.1:2379"}}},
		{"username only", EtcdResolverConfig{Endpoints: []string{"127.0.0.1:2379"}, AllowInsecure: true, Username: "u"}},
		{"password only", EtcdResolverConfig{Endpoints: []string{"127.0.0.1:2379"}, AllowInsecure: true, Password: "p"}},
		{"negative dial timeout", EtcdResolverConfig{Endpoints: []string{"127.0.0.1:2379"}, AllowInsecure: true, DialTimeout: -time.Second}},
		{"negative lease ttl", EtcdResolverConfig{Endpoints: []string{"127.0.0.1:2379"}, AllowInsecure: true, LeaseTTL: -time.Second}},
		{"cert without key", EtcdResolverConfig{Endpoints: []string{"127.0.0.1:2379"}, AllowInsecure: true, TLS: &EtcdTLSConfig{CertFile: "c"}}},
		{"missing ca file", EtcdResolverConfig{Endpoints: []string{"127.0.0.1:2379"}, AllowInsecure: true, TLS: &EtcdTLSConfig{CAFile: "missing-ca.pem"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewEtcdResolver(tc.cfg)
			if r != nil || !errors.Is(err, ErrInvalidConfig) {
				if r != nil {
					_ = r.Close()
				}
				t.Fatalf("NewEtcdResolver = (%v, %v), want ErrInvalidConfig", r, err)
			}
		})
	}

	t.Run("valid insecure config constructed without network", func(t *testing.T) {
		r, err := NewEtcdResolver(EtcdResolverConfig{
			Endpoints:     []string{"127.0.0.1:1"},
			AllowInsecure: true,
			DialTimeout:   50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewEtcdResolver: %v", err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("valid TLS config", func(t *testing.T) {
		files := generateTLSFiles(t, "etcd-client")
		r, err := NewEtcdResolver(EtcdResolverConfig{
			Endpoints: []string{"127.0.0.1:1"},
			TLS: &EtcdTLSConfig{
				CAFile:     files.ca,
				CertFile:   files.cert,
				KeyFile:    files.key,
				ServerName: "localhost",
			},
			DialTimeout: 50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewEtcdResolver(TLS): %v", err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}
