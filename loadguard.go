package reachcache

import "sync"

type loadSnapshot struct {
	epoch   uint64
	version uint64
}

// loadState tracks mutations to one key while at least one load is in flight.
type loadState struct {
	version uint64
	loads   int
}

// loadGuard prevents a slow load from writing stale data over a concurrent
// Set, SetWithTTL, Delete or Clear. states only holds keys with in-flight
// loads and entries are deleted when the last load ends, so memory is bounded
// by concurrency rather than by the key space.
type loadGuard struct {
	metaMu sync.Mutex
	states map[string]*loadState
	epoch  uint64
}

func newLoadGuard() *loadGuard {
	return &loadGuard{states: make(map[string]*loadState)}
}

// begin registers an in-flight load for key and returns its version snapshot.
func (g *loadGuard) begin(key string) loadSnapshot {
	g.metaMu.Lock()
	st := g.states[key]
	if st == nil {
		st = &loadState{}
		g.states[key] = st
	}
	st.loads++
	snap := loadSnapshot{epoch: g.epoch, version: st.version}
	g.metaMu.Unlock()
	return snap
}

// mutation records a write or delete to key. It only tracks keys that
// currently have a load in flight.
func (g *loadGuard) mutation(key string) {
	g.metaMu.Lock()
	if st := g.states[key]; st != nil {
		st.version++
	}
	g.metaMu.Unlock()
}

// bumpEpoch invalidates every in-flight load (Clear).
func (g *loadGuard) bumpEpoch() {
	g.metaMu.Lock()
	g.epoch++
	g.metaMu.Unlock()
}

// unchangedLocked reports whether snap still matches the current epoch and
// key version. Caller must hold g.metaMu.
func (g *loadGuard) unchangedLocked(key string, snap loadSnapshot) bool {
	if g.epoch != snap.epoch {
		return false
	}
	st := g.states[key]
	return st != nil && st.version == snap.version
}

// end releases one in-flight load reference and removes the key state when no
// loads remain.
func (g *loadGuard) end(key string) {
	g.metaMu.Lock()
	if st := g.states[key]; st != nil {
		st.loads--
		if st.loads == 0 {
			delete(g.states, key)
		}
	}
	g.metaMu.Unlock()
}
