package store

import (
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
)

type evictionEvent struct {
	key   string
	value Value
}

// callbackDispatcher delivers eviction events serially on a dedicated
// goroutine. Events are queued by store operations and never invoke user code
// while a store lock is held.
type callbackDispatcher struct {
	fn     func(key string, value Value)
	logger *slog.Logger

	mu     sync.Mutex
	cond   *sync.Cond
	queue  []evictionEvent
	closed bool
	done   chan struct{}

	// gid is the goroutine id currently invoking a user callback (0 if none).
	gid atomic.Uint64
}

func newCallbackDispatcher(fn func(key string, value Value), logger *slog.Logger) *callbackDispatcher {
	d := &callbackDispatcher{
		fn:     fn,
		logger: logger,
		done:   make(chan struct{}),
	}
	d.cond = sync.NewCond(&d.mu)
	go d.loop()
	return d
}

func (d *callbackDispatcher) enqueue(events ...evictionEvent) {
	if len(events) == 0 {
		return
	}
	d.mu.Lock()
	if !d.closed {
		d.queue = append(d.queue, events...)
		d.cond.Signal()
	}
	d.mu.Unlock()
}

func (d *callbackDispatcher) loop() {
	defer close(d.done)
	for {
		d.mu.Lock()
		for len(d.queue) == 0 && !d.closed {
			d.cond.Wait()
		}
		if len(d.queue) == 0 && d.closed {
			d.mu.Unlock()
			return
		}
		ev := d.queue[0]
		d.queue[0] = evictionEvent{}
		d.queue = d.queue[1:]
		if len(d.queue) == 0 {
			d.queue = nil
		}
		d.mu.Unlock()

		d.gid.Store(goroutineID())
		d.invoke(ev)
		d.gid.Store(0)
	}
}

func (d *callbackDispatcher) invoke(ev evictionEvent) {
	defer func() {
		if r := recover(); r != nil && d.logger != nil {
			d.logger.Error("store: eviction callback panicked",
				"key", ev.key, "panic", r)
		}
	}()
	d.fn(ev.key, ev.value)
}

// close asks the dispatcher to drain queued events and stop. When called from
// inside a callback running on the dispatcher goroutine it does not wait, to
// avoid a self-deadlock; otherwise it waits until the queue is fully drained.
func (d *callbackDispatcher) close() {
	d.mu.Lock()
	d.closed = true
	d.cond.Broadcast()
	d.mu.Unlock()
	if !d.runningOnDispatcher() {
		<-d.done
	}
}

func (d *callbackDispatcher) runningOnDispatcher() bool {
	gid := d.gid.Load()
	return gid != 0 && gid == goroutineID()
}

// goroutineID parses the current goroutine id from runtime.Stack. It is only
// used to detect reentrant Close calls from inside an eviction callback.
func goroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	b := buf[:n]
	if len(b) < len(prefix) {
		return 0
	}
	var id uint64
	for i := len(prefix); i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			break
		}
		id = id*10 + uint64(c-'0')
	}
	return id
}
