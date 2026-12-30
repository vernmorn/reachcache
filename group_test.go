package reachcache

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vernmorn/reachcache/store"
)

type getResult struct {
	view ByteView
	err  error
}

func newTestGroup(t *testing.T, cfg GroupConfig) *Group {
	t.Helper()
	if cfg.Name == "" {
		cfg.Name = "test"
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = 1 << 20
	}
	g, err := NewGroup(cfg)
	if err != nil {
		t.Fatalf("NewGroup(%+v): %v", cfg.Name, err)
	}
	t.Cleanup(g.Close)
	return g
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitResult(t *testing.T, ch <-chan getResult) getResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Get result")
		return getResult{}
	}
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		runtime.Gosched()
	}
}

func guardStates(g *Group) int {
	g.guard.metaMu.Lock()
	defer g.guard.metaMu.Unlock()
	return len(g.guard.states)
}

type gate struct {
	ch   chan struct{}
	once sync.Once
}

func newGate() *gate { return &gate{ch: make(chan struct{})} }
func (g *gate) release() {
	g.once.Do(func() { close(g.ch) })
}
func (g *gate) wait() { <-g.ch }

func TestNewGroupValidation(t *testing.T) {
	invalid := []GroupConfig{
		{Name: "", MaxBytes: 1},
		{Name: "bad/name", MaxBytes: 1},
		{Name: strings.Repeat("a", 129), MaxBytes: 1},
		{Name: "ok", MaxBytes: 0},
		{Name: "ok", MaxBytes: -1},
		{Name: "ok", MaxBytes: 1, TTL: -time.Second},
		{Name: "ok", MaxBytes: 1, Store: store.Config{Policy: store.Policy("lfu")}},
		{Name: "ok", MaxBytes: 1, Store: store.Config{Buckets: 3}},
		{Name: "ok", MaxBytes: 1, Store: store.Config{CleanupInterval: -time.Second}},
	}
	for _, cfg := range invalid {
		g, err := NewGroup(cfg)
		if g != nil || !errors.Is(err, ErrInvalidConfig) {
			if g != nil {
				g.Close()
			}
			t.Errorf("NewGroup(%+v) = (%v, %v), want ErrInvalidConfig", cfg, g, err)
		}
	}

	for _, name := range []string{"a", "a.b_c-1", "Group123"} {
		g, err := NewGroup(GroupConfig{Name: name, MaxBytes: 16, Store: store.Config{CleanupInterval: time.Hour}})
		if err != nil {
			t.Errorf("NewGroup valid name %q: %v", name, err)
			continue
		}
		g.Close()
	}
}

func TestNewGroupCustomStoreFactory(t *testing.T) {
	var captured store.Options
	evicted := func(string, store.Value) {}
	g, err := NewGroup(GroupConfig{
		Name:     "custom",
		MaxBytes: 256,
		TTL:      time.Second,
		Store: store.Config{
			Policy:          store.PolicyLRU,
			Buckets:         2,
			ProtectedRatio:  0.5,
			CleanupInterval: time.Hour,
			OnEvicted:       evicted,
		},
		NewStore: func(opts store.Options) (store.Store, error) {
			captured = opts
			return store.New(opts)
		},
	})
	if err != nil {
		t.Fatalf("NewGroup: %v", err)
	}
	defer g.Close()

	if captured.MaxBytes != 256 || captured.Policy != store.PolicyLRU || captured.Buckets != 2 ||
		captured.ProtectedRatio != 0.5 || captured.CleanupInterval != time.Hour {
		t.Fatalf("factory options = %+v", captured)
	}
	if captured.OnEvicted == nil {
		t.Fatal("factory options lost OnEvicted")
	}

	sentinel := errors.New("factory broke")
	_, err = NewGroup(GroupConfig{
		Name: "failing", MaxBytes: 1,
		NewStore: func(store.Options) (store.Store, error) { return nil, sentinel },
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("factory error = %v, want wrapped sentinel", err)
	}

	_, err = NewGroup(GroupConfig{
		Name: "nil-store", MaxBytes: 1,
		NewStore: func(store.Options) (store.Store, error) { return nil, nil },
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil store error = %v, want ErrInvalidConfig", err)
	}
}

func TestGroupGetSetDeleteBasics(t *testing.T) {
	var loads atomic.Int32
	getter := GetterFunc(func(_ context.Context, key string) ([]byte, error) {
		loads.Add(1)
		return []byte("loaded:" + key), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "basics", MaxBytes: 1 << 20, Getter: getter})
	ctx := context.Background()

	v, err := g.Get(ctx, "a")
	if err != nil || v.String() != "loaded:a" {
		t.Fatalf("first Get(a) = (%q, %v), want loaded:a", v.String(), err)
	}
	st := g.Stats()
	if st.Hits != 0 || st.Misses != 1 || st.Loads != 1 || st.LoadErrors != 0 {
		t.Fatalf("stats after first load = %+v", st)
	}

	v, err = g.Get(ctx, "a")
	if err != nil || v.String() != "loaded:a" {
		t.Fatalf("second Get(a) = (%q, %v)", v.String(), err)
	}
	if loads.Load() != 1 {
		t.Fatalf("getter calls = %d, want 1", loads.Load())
	}
	st = g.Stats()
	if st.Hits != 1 || st.Misses != 1 || st.Loads != 1 {
		t.Fatalf("stats after hit = %+v", st)
	}

	if err := g.Set(ctx, "a", []byte("manual")); err != nil {
		t.Fatalf("Set(a): %v", err)
	}
	if v, err := g.Get(ctx, "a"); err != nil || v.String() != "manual" {
		t.Fatalf("Get(a) after Set = (%q, %v), want manual", v.String(), err)
	}
	if loads.Load() != 1 {
		t.Fatalf("getter called on Set value: calls=%d", loads.Load())
	}

	// Set copies its input.
	buf := []byte("copy")
	if err := g.Set(ctx, "c", buf); err != nil {
		t.Fatal(err)
	}
	buf[0] = 'X'
	if v, err := g.Get(ctx, "c"); err != nil || v.String() != "copy" {
		t.Fatalf("Get(c) after mutating input = (%q, %v), want copy", v.String(), err)
	}

	// Empty values are valid.
	if err := g.Set(ctx, "empty", nil); err != nil {
		t.Fatalf("Set(empty): %v", err)
	}
	if v, err := g.Get(ctx, "empty"); err != nil || v.Len() != 0 {
		t.Fatalf("Get(empty) = (%q, %v), want empty value", v.String(), err)
	}

	// Empty keys are rejected uniformly.
	before := loads.Load()
	if _, err := g.Get(ctx, ""); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("Get empty key = %v, want ErrKeyRequired", err)
	}
	if err := g.Set(ctx, "", []byte("v")); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("Set empty key = %v, want ErrKeyRequired", err)
	}
	if err := g.SetWithTTL(ctx, "", []byte("v"), 0); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("SetWithTTL empty key = %v, want ErrKeyRequired", err)
	}
	if err := g.Delete(ctx, ""); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("Delete empty key = %v, want ErrKeyRequired", err)
	}
	if loads.Load() != before {
		t.Fatal("empty-key Get invoked getter")
	}

	if err := g.SetWithTTL(ctx, "c", []byte("ttl"), -time.Second); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("SetWithTTL negative = %v, want ErrInvalidTTL", err)
	}
	if v, err := g.Get(ctx, "c"); err != nil || v.String() != "copy" {
		t.Fatalf("failed SetWithTTL changed c: (%q, %v)", v.String(), err)
	}

	if err := g.Delete(ctx, "absent"); err != nil {
		t.Fatalf("Delete(absent) = %v, want nil", err)
	}
	if err := g.Delete(ctx, "c"); err != nil {
		t.Fatalf("Delete(c) = %v", err)
	}
	if v, err := g.Get(ctx, "c"); err != nil || v.String() != "loaded:c" {
		t.Fatalf("Get(c) after Delete = (%q, %v), want reload", v.String(), err)
	}

	g.Clear()
	st = g.Stats()
	if st.Entries != 0 || st.Bytes != 0 || st.Hits+st.Misses == 0 || st.Loads == 0 {
		t.Fatalf("stats after Clear = %+v", st)
	}
	if v, err := g.Get(ctx, "a"); err != nil || v.String() != "loaded:a" {
		t.Fatalf("Get(a) after Clear = (%q, %v), want reload", v.String(), err)
	}
	st = g.Stats()
	if st.Name != "basics" || st.Closed || st.MaxBytes != 1<<20 || st.Entries != 1 {
		t.Fatalf("final stats = %+v", st)
	}
}

func TestGroupGetterBehavior(t *testing.T) {
	ctx := context.Background()

	t.Run("nil getter", func(t *testing.T) {
		g := newTestGroup(t, GroupConfig{Name: "nil-getter", MaxBytes: 1024})
		if _, err := g.Get(ctx, "x"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get with nil getter = %v, want ErrNotFound", err)
		}
		st := g.Stats()
		if st.Misses != 1 || st.Loads != 0 || st.LoadErrors != 0 || st.Entries != 0 {
			t.Fatalf("stats = %+v", st)
		}
		if n := guardStates(g); n != 0 {
			t.Fatalf("loadGuard retained %d states", n)
		}
	})

	t.Run("error wrapped and retried", func(t *testing.T) {
		sentinel := errors.New("db down")
		var attempts atomic.Int32
		g := newTestGroup(t, GroupConfig{
			Name: "getter-error", MaxBytes: 1024,
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				if attempts.Add(1) == 1 {
					return nil, sentinel
				}
				return []byte("ok"), nil
			}),
		})
		_, err := g.Get(ctx, "k")
		if err == nil || !errors.Is(err, sentinel) {
			t.Fatalf("first Get = %v, want wrapped sentinel", err)
		}
		if !strings.Contains(err.Error(), `getter for "k"`) {
			t.Fatalf("error message = %q", err.Error())
		}
		st := g.Stats()
		if st.Loads != 1 || st.LoadErrors != 1 || st.Entries != 0 {
			t.Fatalf("stats after error = %+v", st)
		}
		if n := guardStates(g); n != 0 {
			t.Fatalf("loadGuard retained %d states after error", n)
		}
		v, err := g.Get(ctx, "k")
		if err != nil || v.String() != "ok" {
			t.Fatalf("second Get = (%q, %v), want ok", v.String(), err)
		}
		st = g.Stats()
		if st.Loads != 2 || st.LoadErrors != 1 || st.Entries != 1 {
			t.Fatalf("stats after retry = %+v", st)
		}
	})

	t.Run("ErrNotFound from getter", func(t *testing.T) {
		g := newTestGroup(t, GroupConfig{
			Name: "getter-notfound", MaxBytes: 1024,
			Getter: GetterFunc(func(context.Context, string) ([]byte, error) {
				return nil, ErrNotFound
			}),
		})
		_, err := g.Get(ctx, "missing")
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get = %v, want ErrNotFound", err)
		}
		if st := g.Stats(); st.Loads != 1 || st.LoadErrors != 1 || st.Entries != 0 {
			t.Fatalf("stats = %+v", st)
		}
	})

	t.Run("panic converted and recoverable", func(t *testing.T) {
		var attempts atomic.Int32
		g := newTestGroup(t, GroupConfig{
			Name: "getter-panic", MaxBytes: 1024,
			Getter: GetterFunc(func(context.Context, string) ([]byte, error) {
				if attempts.Add(1) == 1 {
					panic("kaboom")
				}
				return []byte("after"), nil
			}),
		})
		_, err := g.Get(ctx, "k")
		if !errors.Is(err, ErrGetterPanic) {
			t.Fatalf("Get after panic = %v, want ErrGetterPanic", err)
		}
		if !strings.Contains(err.Error(), "kaboom") {
			t.Fatalf("panic error lost details: %q", err.Error())
		}
		st := g.Stats()
		if st.Loads != 1 || st.LoadErrors != 1 || st.Entries != 0 {
			t.Fatalf("stats after panic = %+v", st)
		}
		if n := guardStates(g); n != 0 {
			t.Fatalf("loadGuard retained %d states after panic", n)
		}
		v, err := g.Get(ctx, "k")
		if err != nil || v.String() != "after" {
			t.Fatalf("Get after panic recovery = (%q, %v)", v.String(), err)
		}
	})

	t.Run("empty bytes cached", func(t *testing.T) {
		var calls atomic.Int32
		g := newTestGroup(t, GroupConfig{
			Name: "getter-empty", MaxBytes: 1024,
			Getter: GetterFunc(func(context.Context, string) ([]byte, error) {
				calls.Add(1)
				return nil, nil
			}),
		})
		v, err := g.Get(ctx, "empty")
		if err != nil || v.Len() != 0 {
			t.Fatalf("Get = (%q, %v), want empty value", v.String(), err)
		}
		if _, err := g.Get(ctx, "empty"); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 1 {
			t.Fatalf("getter calls = %d, want 1 (empty value must be cached)", calls.Load())
		}
		if st := g.Stats(); st.Loads != 1 || st.Hits != 1 || st.Entries != 1 {
			t.Fatalf("stats = %+v", st)
		}
	})
}

func TestGroupTTLAndSetWithTTL(t *testing.T) {
	g := newTestGroup(t, GroupConfig{Name: "ttl", MaxBytes: 1024, TTL: 30 * time.Millisecond})
	ctx := context.Background()

	if err := g.Set(ctx, "default", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := g.SetWithTTL(ctx, "forever", []byte("v"), 0); err != nil {
		t.Fatal(err)
	}
	if err := g.SetWithTTL(ctx, "short", []byte("v"), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := g.SetWithTTL(ctx, "cleared", []byte("old"), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	// Updating with TTL 0 clears the expiration.
	if err := g.SetWithTTL(ctx, "cleared", []byte("new"), 0); err != nil {
		t.Fatal(err)
	}

	<-time.After(80 * time.Millisecond)

	for _, key := range []string{"default", "short"} {
		if _, err := g.Get(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(%s) = %v, want ErrNotFound after TTL", key, err)
		}
	}
	if v, err := g.Get(ctx, "forever"); err != nil || v.String() != "v" {
		t.Fatalf("Get(forever) = (%q, %v)", v.String(), err)
	}
	if v, err := g.Get(ctx, "cleared"); err != nil || v.String() != "new" {
		t.Fatalf("Get(cleared) = (%q, %v), want new", v.String(), err)
	}
	st := g.Stats()
	if st.Entries != 2 || st.Expirations < 2 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestGroupSingleflightCoalesces(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	var calls atomic.Int32
	getter := GetterFunc(func(context.Context, string) ([]byte, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		gate.wait()
		return []byte("shared"), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "sf", MaxBytes: 1 << 20, Getter: getter})

	const callers = 5
	results := make(chan getResult, callers)
	for i := 0; i < callers; i++ {
		go func() {
			v, err := g.Get(context.Background(), "k")
			results <- getResult{view: v, err: err}
		}()
	}
	waitClosed(t, started, "getter start")
	waitFor(t, func() bool { return g.flight.Waiters("k") == callers-1 }, "all callers to join flight")
	gate.release()

	for i := 0; i < callers; i++ {
		res := waitResult(t, results)
		if res.err != nil || res.view.String() != "shared" {
			t.Fatalf("caller result = (%q, %v), want shared", res.view.String(), res.err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("getter calls = %d, want 1", calls.Load())
	}
	st := g.Stats()
	if st.Loads != 1 || st.Misses != callers || st.Entries != 1 {
		t.Fatalf("stats = %+v", st)
	}
	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}
}

func TestGroupWaiterCancellationIsolated(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	getter := GetterFunc(func(context.Context, string) ([]byte, error) {
		close(started)
		gate.wait()
		return []byte("value"), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "waiter-cancel", MaxBytes: 1 << 20, Getter: getter})

	leaderRes := make(chan getResult, 1)
	go func() {
		v, err := g.Get(context.Background(), "k")
		leaderRes <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "getter start")

	waitCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waiterRes := make(chan getResult, 1)
	go func() {
		v, err := g.Get(waitCtx, "k")
		waiterRes <- getResult{view: v, err: err}
	}()
	waitFor(t, func() bool { return g.flight.Waiters("k") == 1 }, "waiter to join flight")

	cancel()
	res := waitResult(t, waiterRes)
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("waiter error = %v, want context.Canceled", res.err)
	}

	gate.release()
	res = waitResult(t, leaderRes)
	if res.err != nil || res.view.String() != "value" {
		t.Fatalf("leader result = (%q, %v), want value", res.view.String(), res.err)
	}
	if st := g.Stats(); st.Loads != 1 || st.Entries != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestGroupValueTooLarge(t *testing.T) {
	ctx := context.Background()

	g := newTestGroup(t, GroupConfig{Name: "small", MaxBytes: 16})
	if err := g.Set(ctx, "k", make([]byte, 16)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("oversize Set = %v, want ErrValueTooLarge", err)
	}
	if st := g.Stats(); st.Entries != 0 || st.Bytes != 0 {
		t.Fatalf("rejected Set changed stats: %+v", st)
	}

	g2 := newTestGroup(t, GroupConfig{
		Name: "small-get", MaxBytes: 16,
		Getter: GetterFunc(func(context.Context, string) ([]byte, error) {
			return make([]byte, 32), nil
		}),
	})
	if _, err := g2.Get(ctx, "k"); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("oversize loaded value = %v, want ErrValueTooLarge", err)
	}
	if st := g2.Stats(); st.Entries != 0 || st.Loads != 1 || st.LoadErrors != 0 {
		t.Fatalf("stats after oversize load = %+v", st)
	}
	if n := guardStates(g2); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}
}

func TestGroupLeaderCancellationKeepsLoad(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	var calls atomic.Int32
	getter := GetterFunc(func(context.Context, string) ([]byte, error) {
		calls.Add(1)
		close(started)
		gate.wait()
		return []byte("value"), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "leader-cancel", MaxBytes: 1 << 20, Getter: getter})

	ctx, cancel := context.WithCancel(context.Background())
	resCh := make(chan getResult, 1)
	go func() {
		v, err := g.Get(ctx, "k")
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "getter start")
	cancel()

	res := waitResult(t, resCh)
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("canceled leader Get = %v, want context.Canceled", res.err)
	}

	gate.release()
	v, err := g.Get(context.Background(), "k")
	if err != nil || v.String() != "value" {
		t.Fatalf("Get after leader canceled = (%q, %v), want loaded value", v.String(), err)
	}
	if calls.Load() != 1 {
		t.Fatalf("getter calls = %d, want 1", calls.Load())
	}
	if st := g.Stats(); st.Loads != 1 || st.Entries != 1 {
		t.Fatalf("stats = %+v", st)
	}
}
