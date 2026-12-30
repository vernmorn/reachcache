// Package flight implements singleflight request coalescing with per-caller
// cancellation. Concurrent calls with the same key share one execution of fn;
// a caller may stop waiting on its own context without affecting the leader or
// other waiters.
package flight

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Group coalesces concurrent calls with the same key. The zero value is ready
// to use. A Group must not be copied after first use.
type Group struct {
	mu    sync.Mutex
	calls map[string]*call
}

type call struct {
	done chan struct{}
	val  any
	err  error

	// waiters counts callers that joined an existing call. Tests use it to
	// synchronize without sleeping; it is maintained under Group.mu.
	waiters int
}

// Do executes fn once for the given key while calls with that key are in
// flight, and returns the shared result to all callers. A caller whose ctx is
// canceled returns ctx.Err() immediately without affecting the running fn or
// other callers. fn runs with a context derived from ctx that preserves its
// values but is not canceled when ctx is; an empty key is allowed. A nil fn
// returns an error without starting any work. A panic in fn is recovered and
// returned as an error to all waiters. Results are not cached: once a call
// finishes, the next Do for the same key runs fn again.
func (g *Group) Do(ctx context.Context, key string, fn func(ctx context.Context) (any, error)) (any, error) {
	if fn == nil {
		return nil, errors.New("flight: nil fn")
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*call)
	}
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		return wait(ctx, c)
	}
	c := &call{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		loadCtx := context.WithoutCancel(ctx)
		var val any
		var err error
		func() {
			defer func() {
				if r := recover(); r != nil {
					val = nil
					err = fmt.Errorf("flight: fn panicked: %v", r)
				}
			}()
			val, err = fn(loadCtx)
		}()

		g.mu.Lock()
		if g.calls[key] == c {
			delete(g.calls, key)
		}
		c.val = val
		c.err = err
		close(c.done)
		g.mu.Unlock()
	}()

	return wait(ctx, c)
}

// Waiters reports how many callers are currently waiting on an in-flight call
// for key, excluding the leader (which also waits in Do). It is intended for
// diagnostics and deterministic synchronization in tests.
func (g *Group) Waiters(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c := g.calls[key]; c != nil {
		return c.waiters
	}
	return 0
}

func wait(ctx context.Context, c *call) (any, error) {
	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
