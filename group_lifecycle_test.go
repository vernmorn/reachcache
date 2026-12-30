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

func TestCloseWaitsForInFlightLoad(t *testing.T) {
	started := make(chan struct{})
	getter := GetterFunc(func(ctx context.Context, _ string) ([]byte, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	g := newTestGroup(t, GroupConfig{Name: "close-load", MaxBytes: 1 << 20, Getter: getter})

	resCh := make(chan getResult, 1)
	go func() {
		v, err := g.Get(context.Background(), "k")
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "getter start")

	closeDone := make(chan struct{})
	go func() {
		g.Close()
		close(closeDone)
	}()
	waitClosed(t, closeDone, "Close to return")

	res := waitResult(t, resCh)
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("in-flight Get error = %v, want context.Canceled", res.err)
	}
	if !g.Stats().Closed {
		t.Fatal("Stats.Closed = false after Close")
	}
	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}
}

func TestCloseWaitsForDetachedLoadAfterCallerCancel(t *testing.T) {
	started := make(chan struct{})
	gate := newGate()
	t.Cleanup(gate.release)

	getter := GetterFunc(func(context.Context, string) ([]byte, error) {
		close(started)
		gate.wait() // intentionally ignores ctx until released
		return []byte("late"), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "close-detached", MaxBytes: 1 << 20, Getter: getter})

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
		t.Fatalf("canceled caller Get = %v, want context.Canceled", res.err)
	}

	closeDone := make(chan struct{})
	go func() {
		g.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned before detached load finished")
	case <-time.After(50 * time.Millisecond):
	}

	gate.release()
	waitClosed(t, closeDone, "Close after detached load")
	if !g.Stats().Closed {
		t.Fatal("Stats.Closed = false")
	}
	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}
}

func TestClosedGroupOperations(t *testing.T) {
	var loads atomic.Int32
	g, err := NewGroup(GroupConfig{
		Name: "closed-ops", MaxBytes: 1024,
		Getter: GetterFunc(func(context.Context, string) ([]byte, error) {
			loads.Add(1)
			return []byte("v"), nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := g.Set(ctx, "a", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	before := g.Stats()
	g.Close()
	g.Close() // idempotent

	if _, err := g.Get(ctx, "a"); !errors.Is(err, ErrGroupClosed) {
		t.Fatalf("Get after Close = %v, want ErrGroupClosed", err)
	}
	if _, err := g.Get(ctx, ""); !errors.Is(err, ErrGroupClosed) {
		t.Fatalf("Get(empty key) after Close = %v, want ErrGroupClosed", err)
	}
	if err := g.Set(ctx, "a", []byte("x")); !errors.Is(err, ErrGroupClosed) {
		t.Fatalf("Set after Close = %v, want ErrGroupClosed", err)
	}
	if err := g.SetWithTTL(ctx, "a", []byte("x"), time.Second); !errors.Is(err, ErrGroupClosed) {
		t.Fatalf("SetWithTTL after Close = %v, want ErrGroupClosed", err)
	}
	if err := g.Delete(ctx, "a"); !errors.Is(err, ErrGroupClosed) {
		t.Fatalf("Delete after Close = %v, want ErrGroupClosed", err)
	}
	g.Clear()

	after := g.Stats()
	if !after.Closed {
		t.Fatal("Stats.Closed = false")
	}
	if after.Hits != before.Hits || after.Misses != before.Misses || after.Loads != before.Loads {
		t.Fatalf("stats changed after Close: before=%+v after=%+v", before, after)
	}
	if after.Entries != before.Entries || after.Bytes != before.Bytes || after.MaxBytes != before.MaxBytes {
		t.Fatalf("store stats not preserved: before=%+v after=%+v", before, after)
	}
	if loads.Load() != 0 {
		t.Fatalf("getter called after Close: %d", loads.Load())
	}

	// Concurrent repeated Close calls all return.
	done := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			g.Close()
		}()
	}
	go func() { wg.Wait(); close(done) }()
	waitClosed(t, done, "concurrent Close calls")
}

func TestCloseDoesNotEmitCallbacks(t *testing.T) {
	events := make(chan string, 4)
	g, err := NewGroup(GroupConfig{
		Name: "close-no-callback", MaxBytes: 1024,
		Store: store.Config{
			CleanupInterval: time.Hour,
			OnEvicted: func(key string, _ store.Value) {
				events <- key
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Set(context.Background(), "a", []byte("v")); err != nil {
		t.Fatal(err)
	}
	g.Close()

	// Close drains the callback queue, so if Close had emitted events they
	// would already have been delivered.
	select {
	case key := <-events:
		t.Fatalf("Close emitted eviction callback for %q", key)
	default:
	}
}

func TestCallbackReentrantGroupClose(t *testing.T) {
	var g *Group
	done := make(chan struct{})
	var once sync.Once

	g, err := NewGroup(GroupConfig{
		Name: "callback-close", MaxBytes: 1024,
		Store: store.Config{
			CleanupInterval: time.Hour,
			OnEvicted: func(key string, _ store.Value) {
				if key != "a" {
					return
				}
				ctx := context.Background()
				if err := g.Set(ctx, "b", []byte("x")); err != nil {
					t.Errorf("callback Set(b): %v", err)
				}
				if _, err := g.Get(ctx, "b"); err != nil {
					t.Errorf("callback Get(b): %v", err)
				}
				if err := g.Delete(ctx, "b"); err != nil {
					t.Errorf("callback Delete(b): %v", err)
				}
				g.Close()
				once.Do(func() { close(done) })
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := g.Set(ctx, "a", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := g.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, done, "callback-initiated Group.Close")
	if _, err := g.Get(ctx, "b"); !errors.Is(err, ErrGroupClosed) {
		t.Fatalf("Get after callback Close = %v, want ErrGroupClosed", err)
	}

	closeDone := make(chan struct{})
	go func() {
		g.Close()
		close(closeDone)
	}()
	waitClosed(t, closeDone, "external Close after callback Close")
}

func TestGroupConcurrentOperations(t *testing.T) {
	getter := GetterFunc(func(_ context.Context, key string) ([]byte, error) {
		return []byte("v:" + key), nil
	})
	g := newTestGroup(t, GroupConfig{Name: "conc", MaxBytes: 512, Getter: getter})
	ctx := context.Background()

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				key := "k" + string(rune('0'+(w*5+i)%32))
				switch i % 5 {
				case 0:
					if err := g.Set(ctx, key, []byte("set-value")); err != nil {
						t.Errorf("Set: %v", err)
					}
				case 1:
					if _, err := g.Get(ctx, key); err != nil {
						t.Errorf("Get: %v", err)
					}
				case 2:
					if err := g.SetWithTTL(ctx, key, []byte("ttl"), time.Minute); err != nil {
						t.Errorf("SetWithTTL: %v", err)
					}
				case 3:
					if err := g.Delete(ctx, key); err != nil {
						t.Errorf("Delete: %v", err)
					}
				case 4:
					if i%50 == 4 {
						g.Clear()
					} else if _, err := g.Get(ctx, key); err != nil {
						t.Errorf("Get: %v", err)
					}
				}
			}
		}(w)
	}
	wg.Wait()

	st := g.Stats()
	if st.Closed || st.Bytes < 0 || st.Bytes > st.MaxBytes || st.Entries < 0 {
		t.Fatalf("stats out of range: %+v", st)
	}
	v, err := g.Get(ctx, "final")
	if err != nil || v.String() != "v:final" {
		t.Fatalf("Get(final) = (%q, %v), want v:final", v.String(), err)
	}
	if n := guardStates(g); n != 0 {
		t.Fatalf("loadGuard retained %d states", n)
	}
}
