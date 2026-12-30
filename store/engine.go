package store

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// engine is the shared Store implementation. Policy-specific ordering lives on
// bucket; byte accounting, TTL, cleanup, callbacks and lifecycle are shared.
type engine struct {
	maxBytes        int64
	buckets         []*bucket
	bucketMask      uint64
	policy          Policy
	cleanupInterval time.Duration
	callbacks       *callbackDispatcher

	usedBytes   atomic.Int64
	evictions   atomic.Uint64
	expirations atomic.Uint64

	// lifeMu gates public operations against Close. Operations hold RLock for
	// their full duration (including callback enqueue); Close takes Lock after
	// rejecting new operations so no new events can be produced afterwards.
	lifeMu sync.RWMutex

	closed        atomic.Bool
	closeComplete atomic.Bool
	finalEntries  atomic.Int64
	finalBytes    atomic.Int64

	closeMu      sync.Mutex
	closeStarted bool
	closeDone    chan struct{}

	stopCleanup chan struct{}
	cleanupDone chan struct{}
}

// New validates opts and constructs a Store. It returns an error wrapping
// ErrInvalidConfig when options are invalid.
func New(opts Options) (Store, error) {
	policy, buckets, ratio, cleanup, err := validateOptions(opts)
	if err != nil {
		return nil, err
	}

	e := &engine{
		maxBytes:        opts.MaxBytes,
		buckets:         make([]*bucket, buckets),
		bucketMask:      uint64(buckets - 1),
		policy:          policy,
		cleanupInterval: cleanup,
		closeDone:       make(chan struct{}),
		stopCleanup:     make(chan struct{}),
		cleanupDone:     make(chan struct{}),
	}

	protectedTarget := int64(0)
	if policy == PolicyLRU2 {
		protectedTarget = int64(float64(opts.MaxBytes) * ratio / float64(buckets))
	}
	for i := range e.buckets {
		e.buckets[i] = newBucket(policy, protectedTarget)
	}

	if opts.OnEvicted != nil {
		e.callbacks = newCallbackDispatcher(opts.OnEvicted, opts.Logger)
	}

	go e.cleanupLoop()
	return e, nil
}

func validateOptions(opts Options) (Policy, int, float64, time.Duration, error) {
	if opts.MaxBytes <= 0 {
		return "", 0, 0, 0, fmt.Errorf("%w: MaxBytes must be > 0", ErrInvalidConfig)
	}

	policy := opts.Policy
	switch policy {
	case "":
		policy = PolicyLRU2
	case PolicyLRU, PolicyLRU2:
	default:
		return "", 0, 0, 0, fmt.Errorf("%w: unknown policy %q", ErrInvalidConfig, opts.Policy)
	}

	buckets := opts.Buckets
	if buckets == 0 {
		buckets = defaultBuckets
	}
	if buckets < 1 || buckets > maxBuckets || buckets&(buckets-1) != 0 {
		return "", 0, 0, 0, fmt.Errorf("%w: Buckets must be a power of two in [1,%d], got %d",
			ErrInvalidConfig, maxBuckets, opts.Buckets)
	}

	ratio := opts.ProtectedRatio
	if ratio == 0 {
		ratio = defaultProtectedRatio
	}
	if ratio <= 0 || ratio >= 1 {
		return "", 0, 0, 0, fmt.Errorf("%w: ProtectedRatio must be in (0,1), got %v",
			ErrInvalidConfig, opts.ProtectedRatio)
	}

	cleanup := opts.CleanupInterval
	if cleanup == 0 {
		cleanup = defaultCleanupInterval
	}
	if cleanup < 0 {
		return "", 0, 0, 0, fmt.Errorf("%w: CleanupInterval must not be negative", ErrInvalidConfig)
	}

	return policy, buckets, ratio, cleanup, nil
}

func fnv1a64(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func (e *engine) bucketIndex(key string) int {
	return int(fnv1a64(key) & e.bucketMask)
}

func (e *engine) bucketFor(key string) *bucket {
	return e.buckets[e.bucketIndex(key)]
}

// Get returns the value for key. Expired entries are removed lazily and
// produce an eviction event.
func (e *engine) Get(key string) (Value, bool) {
	if e.closed.Load() {
		return nil, false
	}
	e.lifeMu.RLock()
	defer e.lifeMu.RUnlock()
	if e.closed.Load() {
		return nil, false
	}

	b := e.bucketFor(key)
	now := time.Now()

	b.mu.Lock()
	ent, ok := b.items[key]
	if !ok {
		b.mu.Unlock()
		return nil, false
	}
	if ent.expired(now) {
		ev := e.removeLocked(b, ent)
		b.mu.Unlock()
		e.expirations.Add(1)
		e.enqueue([]evictionEvent{ev})
		return nil, false
	}
	b.access(ent)
	val := ent.value
	b.mu.Unlock()
	return val, true
}

// Set inserts or updates key. ttl == 0 means no expiry; negative TTL is
// rejected. Entries larger than MaxBytes are rejected. Every successful call
// converges the store back to usedBytes <= MaxBytes before returning.
func (e *engine) Set(key string, value Value, ttl time.Duration) error {
	if e.closed.Load() {
		return ErrClosed
	}
	if value == nil {
		return ErrNilValue
	}
	if ttl < 0 {
		return ErrInvalidTTL
	}
	size := int64(len(key)) + int64(value.Len())
	if size > e.maxBytes {
		return fmt.Errorf("%w: entry size %d exceeds max bytes %d", ErrValueTooLarge, size, e.maxBytes)
	}

	e.lifeMu.RLock()
	defer e.lifeMu.RUnlock()
	if e.closed.Load() {
		return ErrClosed
	}

	var expireAt time.Time
	if ttl > 0 {
		expireAt = time.Now().Add(ttl)
	}

	idx := e.bucketIndex(key)
	b := e.buckets[idx]

	b.mu.Lock()
	if old, ok := b.items[key]; ok {
		delta := size - old.size
		if b.lru2 && old.queue == queueProtected {
			b.protectedBytes += delta
		}
		old.value = value
		old.size = size
		old.expireAt = expireAt
		b.usedBytes += delta
		e.usedBytes.Add(delta)
		b.update(old)
	} else {
		ent := &entry{key: key, value: value, size: size, expireAt: expireAt}
		b.items[key] = ent
		b.usedBytes += size
		e.usedBytes.Add(size)
		b.insert(ent)
	}
	b.mu.Unlock()

	var events []evictionEvent
	e.enforceBudget(idx, &events)
	e.enqueue(events)
	return nil
}

// Delete removes key. It reports whether an unexpired entry was removed. An
// expired entry is physically removed, counted as an expiration, produces an
// event, and returns false.
func (e *engine) Delete(key string) bool {
	if e.closed.Load() {
		return false
	}
	e.lifeMu.RLock()
	defer e.lifeMu.RUnlock()
	if e.closed.Load() {
		return false
	}

	b := e.bucketFor(key)
	now := time.Now()

	b.mu.Lock()
	ent, ok := b.items[key]
	if !ok {
		b.mu.Unlock()
		return false
	}
	wasExpired := ent.expired(now)
	ev := e.removeLocked(b, ent)
	b.mu.Unlock()

	if wasExpired {
		e.expirations.Add(1)
	}
	e.enqueue([]evictionEvent{ev})
	return !wasExpired
}

// Clear removes all entries and emits an event for each. Cumulative counters
// are preserved and the store remains usable.
func (e *engine) Clear() {
	if e.closed.Load() {
		return
	}
	e.lifeMu.RLock()
	defer e.lifeMu.RUnlock()
	if e.closed.Load() {
		return
	}

	for _, b := range e.buckets {
		var events []evictionEvent
		b.mu.Lock()
		for _, ent := range b.items {
			events = append(events, e.removeLocked(b, ent))
		}
		b.mu.Unlock()
		e.enqueue(events)
	}
}

// Len reports the number of non-expired entries.
func (e *engine) Len() int {
	if e.closed.Load() {
		return 0
	}
	e.lifeMu.RLock()
	defer e.lifeMu.RUnlock()
	if e.closed.Load() {
		return 0
	}
	return e.countEntries(time.Now())
}

func (e *engine) countEntries(now time.Time) int {
	count := 0
	for _, b := range e.buckets {
		b.mu.Lock()
		for _, ent := range b.items {
			if !ent.expired(now) {
				count++
			}
		}
		b.mu.Unlock()
	}
	return count
}

// Stats returns a snapshot of store counters.
func (e *engine) Stats() Stats {
	if e.closeComplete.Load() {
		return e.finalStats()
	}
	e.lifeMu.RLock()
	defer e.lifeMu.RUnlock()
	if e.closeComplete.Load() {
		return e.finalStats()
	}
	return Stats{
		Entries:     e.countEntries(time.Now()),
		Bytes:       e.usedBytes.Load(),
		MaxBytes:    e.maxBytes,
		Evictions:   e.evictions.Load(),
		Expirations: e.expirations.Load(),
	}
}

func (e *engine) finalStats() Stats {
	return Stats{
		Entries:     int(e.finalEntries.Load()),
		Bytes:       e.finalBytes.Load(),
		MaxBytes:    e.maxBytes,
		Evictions:   e.evictions.Load(),
		Expirations: e.expirations.Load(),
	}
}

// removeLocked removes ent from bucket b, updates byte accounting and returns
// the eviction event. Caller must hold b.mu.
func (e *engine) removeLocked(b *bucket, ent *entry) evictionEvent {
	delete(b.items, ent.key)
	b.removePolicy(ent)
	b.usedBytes -= ent.size
	e.usedBytes.Add(-ent.size)
	ev := evictionEvent{key: ent.key, value: ent.value}
	ent.key = ""
	ent.value = nil
	return ev
}

// enforceBudget evicts victims round-robin across buckets until usedBytes fits
// MaxBytes or no bucket has an entry left. Bucket locks are taken one at a
// time and released before moving on.
func (e *engine) enforceBudget(start int, events *[]evictionEvent) {
	if e.usedBytes.Load() <= e.maxBytes {
		return
	}
	n := len(e.buckets)
	idx := start % n
	for e.usedBytes.Load() > e.maxBytes {
		evicted := false
		for i := 0; i < n; i++ {
			if e.usedBytes.Load() <= e.maxBytes {
				return
			}
			bi := (idx + i) % n
			b := e.buckets[bi]
			b.mu.Lock()
			ent := b.victim()
			if ent != nil {
				*events = append(*events, e.removeLocked(b, ent))
				e.evictions.Add(1)
			}
			b.mu.Unlock()
			if ent != nil {
				evicted = true
				idx = (bi + 1) % n
				break
			}
		}
		if !evicted {
			return
		}
	}
}

func (e *engine) enqueue(events []evictionEvent) {
	if e.callbacks == nil || len(events) == 0 {
		return
	}
	e.callbacks.enqueue(events...)
}

func (e *engine) cleanupLoop() {
	ticker := time.NewTicker(e.cleanupInterval)
	defer ticker.Stop()
	defer close(e.cleanupDone)

	for {
		select {
		case <-e.stopCleanup:
			return
		case <-ticker.C:
			if e.closed.Load() {
				return
			}
			e.lifeMu.RLock()
			if e.closed.Load() {
				e.lifeMu.RUnlock()
				return
			}
			e.cleanupExpired()
			e.lifeMu.RUnlock()
		}
	}
}

func (e *engine) cleanupExpired() {
	now := time.Now()
	for _, b := range e.buckets {
		var events []evictionEvent
		b.mu.Lock()
		for _, ent := range b.items {
			if ent.expired(now) {
				events = append(events, e.removeLocked(b, ent))
				e.expirations.Add(1)
			}
		}
		b.mu.Unlock()
		e.enqueue(events)
	}
}

// Close stops background work, releases entry references and waits for
// queued eviction callbacks to drain. It is idempotent. Close does not emit
// eviction events; call Clear first if callbacks are desired.
func (e *engine) Close() {
	e.closeMu.Lock()
	if e.closeStarted {
		done := e.closeDone
		e.closeMu.Unlock()
		if e.callbacks != nil && e.callbacks.runningOnDispatcher() {
			return
		}
		if e.callbacks != nil {
			e.callbacks.close()
		}
		<-done
		return
	}
	e.closeStarted = true
	e.closed.Store(true)
	e.closeMu.Unlock()

	close(e.stopCleanup)
	<-e.cleanupDone

	e.lifeMu.Lock()
	e.finalEntries.Store(int64(e.countEntries(time.Now())))
	e.finalBytes.Store(e.usedBytes.Load())
	e.closeComplete.Store(true)
	for _, b := range e.buckets {
		b.mu.Lock()
		b.reset()
		b.mu.Unlock()
	}
	e.usedBytes.Store(0)
	e.lifeMu.Unlock()

	if e.callbacks != nil {
		e.callbacks.close()
	}
	close(e.closeDone)
}
