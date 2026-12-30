package store

import (
	"container/list"
	"sync"
	"time"
)

const (
	queueNone uint8 = iota
	queueProbation
	queueProtected
)

type entry struct {
	key      string
	value    Value
	size     int64
	expireAt time.Time // zero means never expires
	elem     *list.Element
	queue    uint8
}

func (e *entry) expired(now time.Time) bool {
	return !e.expireAt.IsZero() && !now.Before(e.expireAt)
}

type bucket struct {
	mu        sync.Mutex
	items     map[string]*entry
	usedBytes int64

	// LRU-2 fields (unused when lru2 is false).
	lru2            bool
	lru             *list.List
	probation       *list.List
	protected       *list.List
	protectedBytes  int64
	protectedTarget int64
}

func newBucket(policy Policy, protectedTarget int64) *bucket {
	b := &bucket{
		items:           make(map[string]*entry),
		protectedTarget: protectedTarget,
	}
	if policy == PolicyLRU2 {
		b.lru2 = true
		b.probation = list.New()
		b.protected = list.New()
	} else {
		b.lru = list.New()
	}
	return b
}

// reset drops all entries and resets counters without producing events.
// Caller must hold b.mu.
func (b *bucket) reset() {
	b.items = make(map[string]*entry)
	b.usedBytes = 0
	if b.lru2 {
		b.probation.Init()
		b.protected.Init()
		b.protectedBytes = 0
	} else {
		b.lru.Init()
	}
}

// insert places a new entry at the head of the policy order.
// Caller must hold b.mu.
func (b *bucket) insert(ent *entry) {
	ent.queue = queueProbation
	if b.lru2 {
		ent.elem = b.probation.PushFront(ent)
		return
	}
	ent.elem = b.lru.PushFront(ent)
}

// update refreshes an existing entry without changing its queue in LRU-2.
// Caller must hold b.mu.
func (b *bucket) update(ent *entry) {
	if b.lru2 {
		if ent.queue == queueProtected {
			b.protected.MoveToFront(ent.elem)
			b.enforceProtectedTarget()
		} else {
			b.probation.MoveToFront(ent.elem)
		}
		return
	}
	b.lru.MoveToFront(ent.elem)
}

// access records a hit: LRU moves to front; LRU-2 promotes probation entries
// to protected.
// Caller must hold b.mu.
func (b *bucket) access(ent *entry) {
	if b.lru2 {
		if ent.queue == queueProbation {
			b.probation.Remove(ent.elem)
			ent.queue = queueProtected
			ent.elem = b.protected.PushFront(ent)
			b.protectedBytes += ent.size
			b.enforceProtectedTarget()
		} else {
			b.protected.MoveToFront(ent.elem)
		}
		return
	}
	b.lru.MoveToFront(ent.elem)
}

// removePolicy removes ent from its policy list.
// Caller must hold b.mu.
func (b *bucket) removePolicy(ent *entry) {
	if b.lru2 {
		if ent.queue == queueProtected {
			b.protected.Remove(ent.elem)
			b.protectedBytes -= ent.size
		} else {
			b.probation.Remove(ent.elem)
		}
	} else {
		b.lru.Remove(ent.elem)
	}
	ent.elem = nil
	ent.queue = queueNone
}

// victim returns the next entry to evict, or nil when empty.
// Caller must hold b.mu.
func (b *bucket) victim() *entry {
	if b.lru2 {
		if b.probation.Len() > 0 {
			return b.probation.Back().Value.(*entry)
		}
		if b.protected.Len() > 0 {
			return b.protected.Back().Value.(*entry)
		}
		return nil
	}
	if b.lru.Len() > 0 {
		return b.lru.Back().Value.(*entry)
	}
	return nil
}

// enforceProtectedTarget demotes protected tail entries to the probation
// head until protectedBytes is within the per-bucket target.
// Caller must hold b.mu.
func (b *bucket) enforceProtectedTarget() {
	for b.protectedBytes > b.protectedTarget && b.protected.Len() > 0 {
		el := b.protected.Back()
		ent := el.Value.(*entry)
		b.protected.Remove(el)
		ent.queue = queueProbation
		ent.elem = b.probation.PushFront(ent)
		b.protectedBytes -= ent.size
	}
}
