package flight

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testTimeout = 2 * time.Second

type result struct {
	val any
	err error
}

func await(t *testing.T, ch <-chan result) result {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for result")
		return result{}
	}
}

func awaitSignal(t *testing.T, name string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", name)
	}
}

// waitForWaiters blocks until want callers are waiting on key's in-flight call.
func waitForWaiters(t *testing.T, g *Group, key string, want int) {
	t.Helper()
	deadline := time.After(testTimeout)
	for {
		g.mu.Lock()
		got := 0
		if c := g.calls[key]; c != nil {
			got = c.waiters
		}
		g.mu.Unlock()
		if got == want {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for %d waiters on %q (got %d)", want, key, got)
		default:
			runtime.Gosched()
		}
	}
}

func TestDoBasics(t *testing.T) {
	var g Group
	ctx := context.Background()

	got, err := g.Do(ctx, "", func(ctx context.Context) (any, error) {
		if ctx == nil {
			return nil, errors.New("nil context")
		}
		return "ok", nil
	})
	if err != nil || got != "ok" {
		t.Fatalf("empty key call: got (%v, %v), want (ok, nil)", got, err)
	}

	wantErr := errors.New("boom")
	got, err = g.Do(ctx, "err", func(context.Context) (any, error) {
		return nil, wantErr
	})
	if !errors.Is(err, wantErr) || got != nil {
		t.Fatalf("error call: got (%v, %v), want (nil, boom)", got, err)
	}

	_, err = g.Do(ctx, "nil", nil)
	if err == nil {
		t.Fatal("nil fn: got nil error, want non-nil")
	}
	got, err = g.Do(ctx, "nil", func(context.Context) (any, error) { return 7, nil })
	if err != nil || got != 7 {
		t.Fatalf("call after nil fn: got (%v, %v), want (7, nil)", got, err)
	}

	var calls atomic.Int32
	for i := 0; i < 3; i++ {
		got, err = g.Do(ctx, "repeat", func(context.Context) (any, error) {
			return calls.Add(1), nil
		})
		if err != nil || got != int32(i+1) {
			t.Fatalf("repeat call %d: got (%v, %v), want (%d, nil)", i, got, err, i+1)
		}
	}
	if n := calls.Load(); n != 3 {
		t.Fatalf("repeat calls: fn ran %d times, want 3", n)
	}
}

func TestDoDifferentKeysParallel(t *testing.T) {
	var g Group
	ctx := context.Background()

	startedA := make(chan struct{})
	releaseA := make(chan struct{})
	resA := make(chan result, 1)
	go func() {
		v, e := g.Do(ctx, "a", func(context.Context) (any, error) {
			close(startedA)
			<-releaseA
			return "A", nil
		})
		resA <- result{v, e}
	}()
	awaitSignal(t, "key a to start", startedA)

	resB := make(chan result, 1)
	go func() {
		v, e := g.Do(ctx, "b", func(context.Context) (any, error) {
			return "B", nil
		})
		resB <- result{v, e}
	}()
	rB := await(t, resB)
	if rB.err != nil || rB.val != "B" {
		t.Fatalf("key b: got (%v, %v), want (B, nil)", rB.val, rB.err)
	}

	select {
	case r := <-resA:
		t.Fatalf("key a finished before release: (%v, %v)", r.val, r.err)
	default:
	}

	close(releaseA)
	rA := await(t, resA)
	if rA.err != nil || rA.val != "A" {
		t.Fatalf("key a: got (%v, %v), want (A, nil)", rA.val, rA.err)
	}
}

func TestDoSameKeyCoalescesAcrossRounds(t *testing.T) {
	const (
		rounds  = 10
		callers = 8
	)
	var g Group
	const key = "shared"

	for round := 0; round < rounds; round++ {
		started := make(chan struct{})
		release := make(chan struct{})
		var calls atomic.Int32
		fn := func(context.Context) (any, error) {
			calls.Add(1)
			close(started)
			<-release
			return fmt.Sprintf("round-%d", round), nil
		}

		results := make(chan result, callers)
		go func() {
			v, e := g.Do(context.Background(), key, fn)
			results <- result{v, e}
		}()
		awaitSignal(t, "leader fn to start", started)

		for i := 1; i < callers; i++ {
			go func() {
				v, e := g.Do(context.Background(), key, fn)
				results <- result{v, e}
			}()
		}
		waitForWaiters(t, &g, key, callers-1)
		close(release)

		want := fmt.Sprintf("round-%d", round)
		for i := 0; i < callers; i++ {
			r := await(t, results)
			if r.err != nil || r.val != want {
				t.Fatalf("round %d caller %d: got (%v, %v), want (%s, nil)", round, i, r.val, r.err, want)
			}
		}
		if n := calls.Load(); n != 1 {
			t.Fatalf("round %d: fn ran %d times, want 1", round, n)
		}
	}
}

func TestDoWaiterCancelIsolated(t *testing.T) {
	var g Group
	started := make(chan struct{})
	release := make(chan struct{})
	leaderRes := make(chan result, 1)
	go func() {
		v, e := g.Do(context.Background(), "k", func(context.Context) (any, error) {
			close(started)
			<-release
			return "value", nil
		})
		leaderRes <- result{v, e}
	}()
	awaitSignal(t, "leader fn to start", started)

	waiterCtx, cancel := context.WithCancel(context.Background())
	cancelRes := make(chan result, 1)
	go func() {
		v, e := g.Do(waiterCtx, "k", func(context.Context) (any, error) {
			return "unexpected", errors.New("waiter ran fn")
		})
		cancelRes <- result{v, e}
	}()
	waitForWaiters(t, &g, "k", 1)

	cancel()
	rCancel := await(t, cancelRes)
	if !errors.Is(rCancel.err, context.Canceled) || rCancel.val != nil {
		t.Fatalf("canceled waiter: got (%v, %v), want (nil, context.Canceled)", rCancel.val, rCancel.err)
	}

	select {
	case r := <-leaderRes:
		t.Fatalf("leader finished before release: (%v, %v)", r.val, r.err)
	default:
	}

	otherRes := make(chan result, 1)
	go func() {
		v, e := g.Do(context.Background(), "k", func(context.Context) (any, error) {
			return "unexpected", errors.New("second waiter ran fn")
		})
		otherRes <- result{v, e}
	}()
	waitForWaiters(t, &g, "k", 2)
	close(release)

	rLeader := await(t, leaderRes)
	if rLeader.err != nil || rLeader.val != "value" {
		t.Fatalf("leader: got (%v, %v), want (value, nil)", rLeader.val, rLeader.err)
	}
	rOther := await(t, otherRes)
	if rOther.err != nil || rOther.val != "value" {
		t.Fatalf("other waiter: got (%v, %v), want (value, nil)", rOther.val, rOther.err)
	}
}

func TestDoFnContextWithoutCancel(t *testing.T) {
	type ctxKey struct{}
	var g Group

	leaderCtx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "keep"))
	defer cancel()

	started := make(chan struct{})
	release := make(chan struct{})
	fnCtxCh := make(chan context.Context, 1)
	leaderRes := make(chan result, 1)
	go func() {
		v, e := g.Do(leaderCtx, "k", func(ctx context.Context) (any, error) {
			fnCtxCh <- ctx
			close(started)
			<-release
			if got := ctx.Value(ctxKey{}); got != "keep" {
				return nil, fmt.Errorf("missing value: %v", got)
			}
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("fn ctx canceled: %w", err)
			}
			return "value", nil
		})
		leaderRes <- result{v, e}
	}()
	awaitSignal(t, "leader fn to start", started)
	fnCtx := <-fnCtxCh

	cancel()
	rLeader := await(t, leaderRes)
	if !errors.Is(rLeader.err, context.Canceled) {
		t.Fatalf("leader: got (%v, %v), want context.Canceled", rLeader.val, rLeader.err)
	}
	if got := fnCtx.Value(ctxKey{}); got != "keep" {
		t.Fatalf("fn ctx value: got %v, want keep", got)
	}
	if err := fnCtx.Err(); err != nil {
		t.Fatalf("fn ctx canceled after leader cancel: %v", err)
	}
	select {
	case <-fnCtx.Done():
		t.Fatal("fn ctx Done closed after leader cancel")
	default:
	}

	waiterRes := make(chan result, 1)
	go func() {
		v, e := g.Do(context.Background(), "k", func(context.Context) (any, error) {
			return "unexpected", errors.New("waiter ran fn")
		})
		waiterRes <- result{v, e}
	}()
	waitForWaiters(t, &g, "k", 1)
	close(release)
	rWaiter := await(t, waiterRes)
	if rWaiter.err != nil || rWaiter.val != "value" {
		t.Fatalf("waiter: got (%v, %v), want (value, nil)", rWaiter.val, rWaiter.err)
	}
}

func TestDoPanicRecovered(t *testing.T) {
	var g Group
	started := make(chan struct{})
	release := make(chan struct{})
	const callers = 3
	fn := func(context.Context) (any, error) {
		close(started)
		<-release
		panic("boom")
	}

	results := make(chan result, callers)
	go func() {
		v, e := g.Do(context.Background(), "p", fn)
		results <- result{v, e}
	}()
	awaitSignal(t, "leader fn to start", started)
	for i := 1; i < callers; i++ {
		go func() {
			v, e := g.Do(context.Background(), "p", fn)
			results <- result{v, e}
		}()
	}
	waitForWaiters(t, &g, "p", callers-1)
	close(release)

	for i := 0; i < callers; i++ {
		r := await(t, results)
		if r.err == nil || !strings.Contains(r.err.Error(), "boom") {
			t.Fatalf("caller %d: got (%v, %v), want panic error containing boom", i, r.val, r.err)
		}
	}

	got, err := g.Do(context.Background(), "p", func(context.Context) (any, error) {
		return "fresh", nil
	})
	if err != nil || got != "fresh" {
		t.Fatalf("call after panic: got (%v, %v), want (fresh, nil)", got, err)
	}
}

func TestDoConcurrentStress(t *testing.T) {
	const (
		workers    = 16
		iterations = 40
		keyCount   = 4
	)
	var g Group
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iterations)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				key := fmt.Sprintf("key-%d", (w+i)%keyCount)
				v, err := g.Do(context.Background(), key, func(ctx context.Context) (any, error) {
					if ctx == nil {
						return nil, errors.New("nil context")
					}
					return fmt.Sprintf("%s-%d", key, i), nil
				})
				if err != nil || v == nil {
					select {
					case errCh <- fmt.Errorf("worker %d iter %d: (%v, %v)", w, i, v, err):
					default:
					}
					return
				}
			}
		}(w)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stress test timed out")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
