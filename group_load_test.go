package reachcache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vernmorn/reachcache/store"
)

func TestLoadGuardSetDuringLoad(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	var calls atomic.Int32
	getter := GetterFunc(func(context.Context, string) ([]byte, error) {
		calls.Add(1)
		close(started)
		gate.wait()
		return []byte("stale"), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "guard-set", MaxBytes: 1 << 20, Getter: getter})
	ctx := context.Background()

	resCh := make(chan getResult, 1)
	go func() {
		v, err := g.Get(ctx, "k")
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "load to begin")
	if err := g.Set(ctx, "k", []byte("fresh")); err != nil {
		t.Fatalf("Set during load: %v", err)
	}
	gate.release()

	res := waitResult(t, resCh)
	if res.err != nil || res.view.String() != "fresh" {
		t.Fatalf("Get interrupted by Set = (%q, %v), want fresh cached value", res.view.String(), res.err)
	}
	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}
	v, err := g.Get(ctx, "k")
	if err != nil || v.String() != "fresh" {
		t.Fatalf("subsequent Get = (%q, %v), want fresh", v.String(), err)
	}
	if calls.Load() != 1 {
		t.Fatalf("getter calls = %d, want 1", calls.Load())
	}
}

func TestLoadGuardDeleteDuringLoad(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	var calls atomic.Int32
	getter := GetterFunc(func(_ context.Context, key string) ([]byte, error) {
		if calls.Add(1) == 1 {
			close(started)
			gate.wait()
			return []byte("stale"), nil
		}
		return []byte("fresh"), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "guard-delete", MaxBytes: 1 << 20, Getter: getter})
	ctx := context.Background()

	resCh := make(chan getResult, 1)
	go func() {
		v, err := g.Get(ctx, "k")
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "load to begin")
	if err := g.Delete(ctx, "k"); err != nil {
		t.Fatalf("Delete during load: %v", err)
	}
	gate.release()

	res := waitResult(t, resCh)
	if res.err != nil || res.view.String() != "stale" {
		t.Fatalf("Get interrupted by Delete = (%q, %v), want loaded value", res.view.String(), res.err)
	}
	if got := g.Stats().Entries; got != 0 {
		t.Fatalf("deleted key was resurrected: entries=%d", got)
	}
	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}

	v, err := g.Get(ctx, "k")
	if err != nil || v.String() != "fresh" {
		t.Fatalf("Get after delete+load = (%q, %v), want fresh", v.String(), err)
	}
	if calls.Load() != 2 {
		t.Fatalf("getter calls = %d, want 2", calls.Load())
	}
	if got := g.Stats().Entries; got != 1 {
		t.Fatalf("entries after reload = %d, want 1", got)
	}
}

func TestLoadGuardClearDuringLoad(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	var calls atomic.Int32
	getter := GetterFunc(func(context.Context, string) ([]byte, error) {
		if calls.Add(1) == 1 {
			close(started)
			gate.wait()
			return []byte("stale"), nil
		}
		return []byte("fresh"), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "guard-clear", MaxBytes: 1 << 20, Getter: getter})
	ctx := context.Background()

	if err := g.Set(ctx, "other", []byte("o")); err != nil {
		t.Fatal(err)
	}
	resCh := make(chan getResult, 1)
	go func() {
		v, err := g.Get(ctx, "k")
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "load to begin")
	g.Clear()
	gate.release()

	res := waitResult(t, resCh)
	if res.err != nil || res.view.String() != "stale" {
		t.Fatalf("Get interrupted by Clear = (%q, %v), want loaded value", res.view.String(), res.err)
	}
	if got := g.Stats().Entries; got != 0 {
		t.Fatalf("Clear did not win over in-flight load: entries=%d", got)
	}
	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}

	v, err := g.Get(ctx, "k")
	if err != nil || v.String() != "fresh" {
		t.Fatalf("Get after Clear+load = (%q, %v), want fresh", v.String(), err)
	}
	if calls.Load() != 2 {
		t.Fatalf("getter calls = %d, want 2", calls.Load())
	}
}

func TestLoadGuardOtherKeyMutationDoesNotBlockCommit(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	var calls atomic.Int32
	getter := GetterFunc(func(_ context.Context, key string) ([]byte, error) {
		calls.Add(1)
		close(started)
		gate.wait()
		return []byte("loaded:" + key), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "guard-other", MaxBytes: 1 << 20, Getter: getter})
	ctx := context.Background()

	resCh := make(chan getResult, 1)
	go func() {
		v, err := g.Get(ctx, "k")
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "load to begin")
	if err := g.Set(ctx, "other", []byte("x")); err != nil {
		t.Fatal(err)
	}
	gate.release()

	res := waitResult(t, resCh)
	if res.err != nil || res.view.String() != "loaded:k" {
		t.Fatalf("Get(k) = (%q, %v)", res.view.String(), res.err)
	}
	if got := g.Stats().Entries; got != 2 {
		t.Fatalf("entries = %d, want 2 (load should commit despite other-key write)", got)
	}
	v, err := g.Get(ctx, "k")
	if err != nil || v.String() != "loaded:k" {
		t.Fatalf("second Get(k) = (%q, %v)", v.String(), err)
	}
	if calls.Load() != 1 {
		t.Fatalf("getter calls = %d, want 1", calls.Load())
	}
}

// injectingStore writes a value during the first Get call of a key while still
// reporting a miss, reproducing a write between the Group miss and the load
// guard registration.
type injectingStore struct {
	store.Store
	key      string
	val      []byte
	getCalls atomic.Int32
}

func (s *injectingStore) Get(key string) (store.Value, bool) {
	if s.getCalls.Add(1) == 1 && key == s.key {
		_ = s.Store.Set(key, NewByteView(s.val), 0)
		return nil, false
	}
	return s.Store.Get(key)
}

func TestLoadGuardRecheckFindsWriteBeforeBegin(t *testing.T) {
	var getterCalls atomic.Int32
	g, err := NewGroup(GroupConfig{
		Name: "guard-recheck", MaxBytes: 1 << 20,
		Getter: GetterFunc(func(context.Context, string) ([]byte, error) {
			getterCalls.Add(1)
			return []byte("getter"), nil
		}),
		Store: store.Config{CleanupInterval: time.Hour},
		NewStore: func(opts store.Options) (store.Store, error) {
			inner, err := store.New(opts)
			if err != nil {
				return nil, err
			}
			return &injectingStore{Store: inner, key: "k", val: []byte("injected")}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()

	v, err := g.Get(context.Background(), "k")
	if err != nil || v.String() != "injected" {
		t.Fatalf("Get = (%q, %v), want injected value from recheck", v.String(), err)
	}
	if getterCalls.Load() != 0 {
		t.Fatalf("getter calls = %d, want 0 when recheck hits", getterCalls.Load())
	}
	st := g.Stats()
	if st.Loads != 0 || st.Misses != 1 || st.Hits != 0 || st.Entries != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestLoadGuardConcurrentSameKeyInterleavings(t *testing.T) {
	// Many concurrent Get/Set/Delete/Clear operations should leave no stale
	// load states and keep byte accounting within bounds.
	getter := GetterFunc(func(_ context.Context, key string) ([]byte, error) {
		return []byte("loaded:" + key), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "guard-race", MaxBytes: 512, Getter: getter})
	ctx := context.Background()

	const workers = 8
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 120; i++ {
				key := "k" + string(rune('0'+(w+i)%4))
				switch i % 5 {
				case 0:
					if err := g.Set(ctx, key, []byte("set-value")); err != nil {
						t.Errorf("Set: %v", err)
					}
				case 1, 2:
					if _, err := g.Get(ctx, key); err != nil && !errors.Is(err, ErrNotFound) {
						t.Errorf("Get: %v", err)
					}
				case 3:
					if err := g.Delete(ctx, key); err != nil {
						t.Errorf("Delete: %v", err)
					}
				case 4:
					if i%25 == 4 {
						g.Clear()
					} else if _, err := g.Get(ctx, key); err != nil && !errors.Is(err, ErrNotFound) {
						t.Errorf("Get: %v", err)
					}
				}
			}
		}(w)
	}
	wg.Wait()

	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}
	st := g.Stats()
	if st.Closed || st.Bytes < 0 || st.Bytes > st.MaxBytes || st.Entries < 0 {
		t.Fatalf("stats out of range: %+v", st)
	}
}
