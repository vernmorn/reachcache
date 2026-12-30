package discovery

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func newTestEtcd(t *testing.T, fake *fakeEtcd) *Etcd {
	t.Helper()
	cfg, _, err := normalizeConfig(EtcdConfig{
		Endpoints:     []string{"fake:2379"},
		AllowInsecure: true,
	})
	if err != nil {
		t.Fatalf("normalizeConfig: %v", err)
	}
	r := newEtcd(cfg, fake)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func waitUntil(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		runtime.Gosched()
	}
}

func recvSnapshot(t *testing.T, ch <-chan []string) []string {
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

func TestNormalizeConfigValidation(t *testing.T) {
	valid := EtcdConfig{Endpoints: []string{" a:2379 ", "b:2379"}, AllowInsecure: true}
	cfg, tlsCfg, err := normalizeConfig(valid)
	if err != nil {
		t.Fatalf("valid config: %v", err)
	}
	if cfg.DialTimeout != 5*time.Second || cfg.LeaseTTL != 15*time.Second || tlsCfg != nil {
		t.Fatalf("defaults = DialTimeout %v LeaseTTL %v tls %v", cfg.DialTimeout, cfg.LeaseTTL, tlsCfg)
	}
	if !reflect.DeepEqual(cfg.Endpoints, []string{"a:2379", "b:2379"}) {
		t.Fatalf("endpoints = %v", cfg.Endpoints)
	}

	cases := []struct {
		name string
		cfg  EtcdConfig
	}{
		{"no endpoints", EtcdConfig{AllowInsecure: true}},
		{"empty endpoint", EtcdConfig{Endpoints: []string{" "}, AllowInsecure: true}},
		{"negative dial", EtcdConfig{Endpoints: []string{"a:1"}, AllowInsecure: true, DialTimeout: -time.Second}},
		{"negative lease", EtcdConfig{Endpoints: []string{"a:1"}, AllowInsecure: true, LeaseTTL: -time.Second}},
		{"username without password", EtcdConfig{Endpoints: []string{"a:1"}, AllowInsecure: true, Username: "u"}},
		{"password without username", EtcdConfig{Endpoints: []string{"a:1"}, AllowInsecure: true, Password: "p"}},
		{"plaintext not allowed", EtcdConfig{Endpoints: []string{"a:1"}}},
		{"cert without key", EtcdConfig{Endpoints: []string{"a:1"}, AllowInsecure: true, TLS: &TLSConfig{CertFile: "c"}}},
		{"key without cert", EtcdConfig{Endpoints: []string{"a:1"}, AllowInsecure: true, TLS: &TLSConfig{KeyFile: "k"}}},
		{"missing ca file", EtcdConfig{Endpoints: []string{"a:1"}, AllowInsecure: true, TLS: &TLSConfig{CAFile: "missing-ca.pem"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := normalizeConfig(tc.cfg); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("normalizeConfig = %v, want ErrInvalidConfig", err)
			}
		})
	}

	r := &Etcd{cfg: EtcdConfig{LeaseTTL: 1500 * time.Millisecond}}
	if got := r.ttlSeconds(); got != 2 {
		t.Fatalf("ttlSeconds(1.5s) = %d, want 2", got)
	}
	r.cfg.LeaseTTL = 100 * time.Millisecond
	if got := r.ttlSeconds(); got != 1 {
		t.Fatalf("ttlSeconds(100ms) = %d, want 1", got)
	}
}

func TestPrefixTrailingSlash(t *testing.T) {
	got := PrefixForService("cache")
	want := "/reachcache/v1/services/cache/members/"
	if got != want {
		t.Fatalf("PrefixForService(cache) = %q, want %q", got, want)
	}
	if strings.HasPrefix("/reachcache/v1/services/cache-admin/members/x", got) {
		t.Fatal("cache prefix matches cache-admin")
	}
}

func TestWatchInitialPrefixIsolationAndEvents(t *testing.T) {
	fake := newFakeEtcd()
	prefix := PrefixForService("svc")
	otherPrefix := PrefixForService("svc-admin")
	fake.putKV(prefix+"b:1", "b:1")
	fake.putKV(prefix+"a:1", "a:1")
	fake.putKV(otherPrefix+"x:1", "x:1")
	revBeforeWatch := fake.currentRev()

	res := newTestEtcd(t, fake)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := res.Watch(ctx, "svc")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"a:1", "b:1"}) {
		t.Fatalf("initial snapshot = %v, want [a:1 b:1]", got)
	}
	waitUntil(t, func() bool { return len(fake.watchRequests()) == 1 }, "initial watch request")
	reqs := fake.watchRequests()
	if len(reqs) != 1 {
		t.Fatalf("watch requests = %d, want 1", len(reqs))
	}
	if reqs[0].key != prefix || !reqs[0].prefix {
		t.Fatalf("watch request = %+v, want prefix %q", reqs[0], prefix)
	}
	if reqs[0].rev != revBeforeWatch+1 {
		t.Fatalf("watch rev = %d, want %d (initial revision + 1)", reqs[0].rev, revBeforeWatch+1)
	}

	// Another service with a shared prefix must not produce an update.
	fake.putKV(otherPrefix+"y:1", "y:1")
	select {
	case snap := <-ch:
		t.Fatalf("unexpected snapshot from other service: %v", snap)
	case <-time.After(50 * time.Millisecond):
	}

	fake.putKV(prefix+"c:1", "c:1")
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"a:1", "b:1", "c:1"}) {
		t.Fatalf("snapshot after put = %v", got)
	}
	fake.deleteKV(prefix + "a:1")
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"b:1", "c:1"}) {
		t.Fatalf("snapshot after delete = %v", got)
	}

	cancel()
	waitUntil(t, func() bool {
		select {
		case _, ok := <-ch:
			return !ok
		default:
			return false
		}
	}, "watch channel to close after context cancel")
}

func TestWatchResyncOnCompaction(t *testing.T) {
	fake := newFakeEtcd()
	prefix := PrefixForService("svc")
	fake.putKV(prefix+"a:1", "a:1")
	res := newTestEtcd(t, fake)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := res.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"a:1"}) {
		t.Fatalf("initial snapshot = %v", got)
	}
	waitUntil(t, func() bool { return len(fake.watchRequests()) == 1 }, "initial watch request")

	fake.compactWatchers()
	fake.putKV(prefix+"b:1", "b:1")
	revAfterPut := fake.currentRev()

	waitUntil(t, func() bool {
		getCalls, _, _, _, _, _ := fake.counts()
		return getCalls >= 2
	}, "resync Get after compaction")
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"a:1", "b:1"}) {
		t.Fatalf("snapshot after compaction resync = %v, want [a:1 b:1]", got)
	}
	waitUntil(t, func() bool { return len(fake.watchRequests()) >= 2 }, "re-watch after compaction")
	reqs := fake.watchRequests()
	if len(reqs) < 2 {
		t.Fatalf("watch requests = %d, want >= 2", len(reqs))
	}
	reWatch := reqs[1]
	if reWatch.key != prefix || reWatch.rev != revAfterPut+1 {
		t.Fatalf("re-watch request = %+v, want prefix %q rev %d", reWatch, prefix, revAfterPut+1)
	}

	// The new watch must be live.
	fake.putKV(prefix+"c:1", "c:1")
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"a:1", "b:1", "c:1"}) {
		t.Fatalf("snapshot after re-watch event = %v", got)
	}
}

func TestWatchResyncOnChannelClose(t *testing.T) {
	fake := newFakeEtcd()
	prefix := PrefixForService("svc")
	fake.putKV(prefix+"a:1", "a:1")
	res := newTestEtcd(t, fake)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := res.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"a:1"}) {
		t.Fatalf("initial snapshot = %v", got)
	}
	waitUntil(t, func() bool { return len(fake.watchRequests()) == 1 }, "initial watch request")

	fake.closeWatchers()
	fake.putKV(prefix+"b:1", "b:1")
	if got := recvSnapshot(t, ch); !reflect.DeepEqual(got, []string{"a:1", "b:1"}) {
		t.Fatalf("snapshot after channel close resync = %v, want [a:1 b:1]", got)
	}
	waitUntil(t, func() bool { return len(fake.watchRequests()) >= 2 }, "re-watch after channel close")
	reqs := fake.watchRequests()
	if len(reqs) < 2 {
		t.Fatalf("watch requests = %d, want >= 2", len(reqs))
	}
}

func TestRegisterKeepAliveReRegisterAndDeregister(t *testing.T) {
	fake := newFakeEtcd()
	res := newTestEtcd(t, fake)
	ctx := context.Background()
	key := memberKey("svc", "a:1")

	if err := res.Register(ctx, "svc", "a:1"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if v, ok := fake.kvValue(key); !ok || v != "a:1" {
		t.Fatalf("registered key %q = (%q, %v), want a:1", key, v, ok)
	}
	lease1 := fake.leaseForKey(key)
	if lease1 == 0 {
		t.Fatal("registered key has no lease")
	}
	waitUntil(t, func() bool {
		_, _, _, _, _, keepAlive := fake.counts()
		return keepAlive >= 1
	}, "keepalive call")

	// Lose the lease/keepalive stream: the resolver must create a new lease
	// and republish the member key.
	fake.failKeepAlive(lease1)
	waitUntil(t, func() bool {
		_, _, grants, _, _, keepAlive := fake.counts()
		return grants >= 2 && keepAlive >= 2
	}, "re-registration after keepalive loss")
	waitUntil(t, func() bool {
		_, ok := fake.kvValue(key)
		lease2 := fake.leaseForKey(key)
		return ok && lease2 != 0 && lease2 != lease1
	}, "re-registered key with new lease")
	_, _, grants, _, _, _ := fake.counts()
	if grants != 2 {
		t.Fatalf("Grant calls = %d, want 2", grants)
	}

	if err := res.Deregister(ctx, "svc", "a:1"); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
	if _, ok := fake.kvValue(key); ok {
		t.Fatal("key still present after Deregister")
	}
	_, _, _, _, revokes, _ := fake.counts()
	if revokes != 1 {
		t.Fatalf("Revoke calls = %d, want 1", revokes)
	}
	// Idempotent second deregister does not revoke again.
	if err := res.Deregister(ctx, "svc", "a:1"); err != nil {
		t.Fatalf("second Deregister: %v", err)
	}
	_, _, _, _, revokes2, _ := fake.counts()
	if revokes2 != revokes {
		t.Fatalf("second Deregister revoked lease again: %d -> %d", revokes, revokes2)
	}
}

func TestRegisterErrorsAndContextTimeout(t *testing.T) {
	fake := newFakeEtcd()
	res := newTestEtcd(t, fake)
	key := memberKey("svc", "a:1")

	fake.grantHook = func(context.Context, int64) error { return errors.New("grant failed") }
	if err := res.Register(context.Background(), "svc", "a:1"); err == nil || !strings.Contains(err.Error(), "grant failed") {
		t.Fatalf("Register with grant error = %v", err)
	}

	fake.grantHook = func(ctx context.Context, _ int64) error {
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := res.Register(ctx, "svc", "a:1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Register with canceled ctx = %v, want context.DeadlineExceeded", err)
	}

	fake.grantHook = nil
	fake.putHook = func(context.Context, string, string) error { return errors.New("put failed") }
	_, _, _, _, revokesBefore, _ := fake.counts()
	if err := res.Register(context.Background(), "svc", "a:1"); err == nil || !strings.Contains(err.Error(), "put member") {
		t.Fatalf("Register with put error = %v", err)
	}
	if _, ok := fake.kvValue(key); ok {
		t.Fatal("key exists after failed Put")
	}
	_, _, _, _, revokesAfter, _ := fake.counts()
	if revokesAfter != revokesBefore+1 {
		t.Fatalf("failed Put did not revoke lease: before=%d after=%d", revokesBefore, revokesAfter)
	}
	res.mu.Lock()
	regCount := len(res.regs)
	res.mu.Unlock()
	if regCount != 0 {
		t.Fatalf("failed Register left %d registrations", regCount)
	}

	fake.putHook = nil
	if err := res.Register(context.Background(), "svc", "a:1"); err != nil {
		t.Fatalf("Register after failures: %v", err)
	}
	if err := res.Deregister(context.Background(), "svc", "a:1"); err != nil {
		t.Fatalf("Deregister: %v", err)
	}
}

func TestWatchAndRegisterAfterClose(t *testing.T) {
	fake := newFakeEtcd()
	res := newTestEtcd(t, fake)
	prefix := PrefixForService("svc")
	fake.putKV(prefix+"a:1", "a:1")
	ctx := context.Background()
	ch, err := res.Watch(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	_ = recvSnapshot(t, ch)

	if err := res.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := res.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("watch channel returned a value after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("watch channel not closed after resolver Close")
	}
	if _, err := res.Watch(ctx, "svc"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Watch after Close = %v, want ErrClosed", err)
	}
	if err := res.Register(ctx, "svc", "a:1"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Register after Close = %v, want ErrClosed", err)
	}
}
