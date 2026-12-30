package reachcache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vernmorn/reachcache/internal/flight"
	"github.com/vernmorn/reachcache/store"
)

const groupStripes = 64

// Getter loads a value from the backing data source on a cache miss.
// Implementations must be safe for concurrent use and should honor ctx
// cancellation.
type Getter interface {
	Get(ctx context.Context, key string) ([]byte, error)
}

// GetterFunc adapts a function to Getter.
type GetterFunc func(ctx context.Context, key string) ([]byte, error)

// Get implements Getter.
func (f GetterFunc) Get(ctx context.Context, key string) ([]byte, error) {
	return f(ctx, key)
}

// GroupConfig configures a cache group. Zero values are not valid for Name
// and MaxBytes; TTL == 0 means entries never expire.
type GroupConfig struct {
	Name     string
	MaxBytes int64
	TTL      time.Duration
	Getter   Getter
	Store    store.Config
	// NewStore optionally replaces the built-in store factory. The factory
	// receives options assembled from MaxBytes, Store and Logger.
	NewStore func(store.Options) (store.Store, error)
	Logger   *slog.Logger
}

type groupStats struct {
	hits          atomic.Uint64
	misses        atomic.Uint64
	loads         atomic.Uint64
	loadErrors    atomic.Uint64
	loadDuration  atomic.Int64 // nanoseconds
	forwards      atomic.Uint64
	forwardErrors atomic.Uint64
}

// groupRouter is the node-side routing/transport contract used by a Group
// created through Node.NewGroup. Standalone Groups have a nil router.
type groupRouter interface {
	ownerFor(key string) (addr string, ok bool)
	localAddr() string
	peerGet(ctx context.Context, addr, group, key string) ([]byte, error)
	peerSet(ctx context.Context, addr, group, key string, value []byte, ttl time.Duration) error
	peerDelete(ctx context.Context, addr, group, key string) error
}

// Group is an isolated cache namespace with a local store, default TTL, data
// source loader and statistics.
type Group struct {
	name   string
	ttl    time.Duration
	getter Getter
	store  store.Store
	logger *slog.Logger
	router groupRouter

	flight flight.Group
	guard  *loadGuard
	stats  groupStats

	// Lock order: clearMu -> stripes[i] -> guard.metaMu -> store internal locks.
	// lifeMu is acquired before all of them and is never nested inside them.
	stripes [groupStripes]sync.Mutex
	clearMu sync.RWMutex

	closed     atomic.Bool
	lifeMu     sync.RWMutex
	baseCtx    context.Context
	baseCancel context.CancelFunc

	// loadMu/loadCond track detached flight goroutines so Close waits for
	// in-flight Getter executions even after their callers have returned.
	loadMu      sync.Mutex
	loadCond    *sync.Cond
	loadsClosed bool
	activeLoads int

	closeMu      sync.Mutex
	closeStarted bool
	closeDone    chan struct{}

	// callbackGID identifies the store callback goroutine during user
	// OnEvicted execution so a callback-initiated Close does not block itself.
	callbackGID atomic.Uint64
}

// NewGroup validates cfg, creates the local store and returns a standalone
// single-node Group.
func NewGroup(cfg GroupConfig) (*Group, error) {
	return newGroup(cfg, nil)
}

func newGroup(cfg GroupConfig, router groupRouter) (*Group, error) {
	if !validGroupName(cfg.Name) {
		return nil, fmt.Errorf("%w: group name %q must match [A-Za-z0-9._-]{1,128}", ErrInvalidConfig, cfg.Name)
	}
	if cfg.MaxBytes <= 0 {
		return nil, fmt.Errorf("%w: MaxBytes must be > 0", ErrInvalidConfig)
	}
	if cfg.TTL < 0 {
		return nil, fmt.Errorf("%w: TTL must not be negative", ErrInvalidConfig)
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	g := &Group{
		name:       cfg.Name,
		ttl:        cfg.TTL,
		getter:     cfg.Getter,
		logger:     cfg.Logger,
		router:     router,
		guard:      newLoadGuard(),
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		closeDone:  make(chan struct{}),
	}
	g.loadCond = sync.NewCond(&g.loadMu)

	storeOpts := store.Options{
		MaxBytes:        cfg.MaxBytes,
		Policy:          cfg.Store.Policy,
		Buckets:         cfg.Store.Buckets,
		ProtectedRatio:  cfg.Store.ProtectedRatio,
		CleanupInterval: cfg.Store.CleanupInterval,
		Logger:          cfg.Logger,
	}
	if cfg.Store.Logger != nil {
		storeOpts.Logger = cfg.Store.Logger
	}
	if userEvicted := cfg.Store.OnEvicted; userEvicted != nil {
		storeOpts.OnEvicted = func(key string, value store.Value) {
			g.callbackGID.Store(currentGoroutineID())
			defer g.callbackGID.Store(0)
			userEvicted(key, value)
		}
	}

	factory := cfg.NewStore
	if factory == nil {
		factory = store.New
	}
	st, err := factory(storeOpts)
	if err != nil {
		baseCancel()
		if errors.Is(err, store.ErrInvalidConfig) {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
		return nil, fmt.Errorf("reachcache: create store: %w", err)
	}
	if st == nil {
		baseCancel()
		return nil, fmt.Errorf("%w: store factory returned nil", ErrInvalidConfig)
	}
	g.store = st
	return g, nil
}

func validGroupName(name string) bool {
	if len(name) < 1 || len(name) > 128 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z':
		case c >= 'A' && c <= 'Z':
		case c >= '0' && c <= '9':
		case c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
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

func (g *Group) stripeFor(key string) *sync.Mutex {
	return &g.stripes[fnv1a64(key)&(groupStripes-1)]
}

func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (g *Group) remoteOwner(key string) (string, bool) {
	if g.router == nil {
		return "", false
	}
	addr, ok := g.router.ownerFor(key)
	if !ok || addr == "" || addr == g.router.localAddr() {
		return "", false
	}
	return addr, true
}

// Get returns the value for key. In a cluster the request is forwarded to the
// key's owner (one hop); otherwise it is served locally, loading through the
// Getter on a miss. Concurrent misses for the same key share one load.
func (g *Group) Get(ctx context.Context, key string) (ByteView, error) {
	if g.closed.Load() {
		return ByteView{}, ErrGroupClosed
	}
	if key == "" {
		return ByteView{}, ErrKeyRequired
	}
	ctx = normalizeContext(ctx)

	g.lifeMu.RLock()
	defer g.lifeMu.RUnlock()
	if g.closed.Load() {
		return ByteView{}, ErrGroupClosed
	}
	if addr, remote := g.remoteOwner(key); remote {
		g.stats.forwards.Add(1)
		data, err := g.router.peerGet(ctx, addr, g.name, key)
		if err != nil {
			g.stats.forwardErrors.Add(1)
			return ByteView{}, err
		}
		return newByteViewOwned(data), nil
	}
	return g.getLocal(ctx, key)
}

// getOwn is the owner-side local path used by RPC handlers. It never routes.
func (g *Group) getOwn(ctx context.Context, key string) (ByteView, error) {
	if g.closed.Load() {
		return ByteView{}, ErrGroupClosed
	}
	if key == "" {
		return ByteView{}, ErrKeyRequired
	}
	ctx = normalizeContext(ctx)

	g.lifeMu.RLock()
	defer g.lifeMu.RUnlock()
	if g.closed.Load() {
		return ByteView{}, ErrGroupClosed
	}
	return g.getLocal(ctx, key)
}

func (g *Group) getLocal(ctx context.Context, key string) (ByteView, error) {
	if raw, ok := g.store.Get(key); ok {
		bv, ok := raw.(ByteView)
		if !ok {
			return ByteView{}, unexpectedStoredValue(raw)
		}
		g.stats.hits.Add(1)
		return bv, nil
	}
	g.stats.misses.Add(1)

	val, err := g.flight.Do(ctx, key, func(loadCtx context.Context) (any, error) {
		return g.loadLeader(loadCtx, key)
	})
	if err != nil {
		return ByteView{}, err
	}
	bv, ok := val.(ByteView)
	if !ok {
		return ByteView{}, fmt.Errorf("reachcache: unexpected load result type %T", val)
	}
	return bv, nil
}

func (g *Group) loadLeader(ctx context.Context, key string) (ByteView, error) {
	g.loadMu.Lock()
	if g.loadsClosed {
		g.loadMu.Unlock()
		return ByteView{}, ErrGroupClosed
	}
	g.activeLoads++
	g.loadMu.Unlock()
	defer g.finishLoad()

	snap := g.guard.begin(key)
	defer g.guard.end(key)

	// Re-check the cache after registering the guard: a write between the
	// initial miss and begin must not be overwritten by this load.
	if raw, ok := g.store.Get(key); ok {
		bv, ok := raw.(ByteView)
		if !ok {
			return ByteView{}, unexpectedStoredValue(raw)
		}
		return bv, nil
	}
	if g.getter == nil {
		return ByteView{}, ErrNotFound
	}

	loadCtx, cancel := g.loadContext(ctx)
	defer cancel()

	start := time.Now()
	g.stats.loads.Add(1)
	data, err := g.callGetter(loadCtx, key)
	elapsed := time.Since(start)
	g.stats.loadDuration.Add(int64(elapsed))
	if err != nil {
		g.stats.loadErrors.Add(1)
		if g.logger != nil {
			g.logger.Warn("reachcache: load failed",
				"group", g.name, "key", key, "duration", elapsed, "error", err)
		}
		return ByteView{}, err
	}

	loaded := NewByteView(data)
	return g.commitLoaded(key, snap, loaded)
}

// loadContext derives the Getter context from the detached leader context
// (values preserved, no cancellation) and cancels it when the Group closes.
func (g *Group) loadContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	if g.baseCtx.Err() != nil {
		cancel()
	}
	stop := context.AfterFunc(g.baseCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (g *Group) finishLoad() {
	g.loadMu.Lock()
	g.activeLoads--
	if g.activeLoads == 0 && g.loadsClosed {
		g.loadCond.Broadcast()
	}
	g.loadMu.Unlock()
}

func (g *Group) callGetter(ctx context.Context, key string) (data []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			data = nil
			err = fmt.Errorf("%w: getter for %q panicked: %v", ErrGetterPanic, key, r)
		}
	}()
	b, err := g.getter.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("reachcache: getter for %q: %w", key, err)
	}
	return b, nil
}

func (g *Group) commitLoaded(key string, snap loadSnapshot, loaded ByteView) (ByteView, error) {
	g.clearMu.RLock()
	stripe := g.stripeFor(key)
	stripe.Lock()

	g.guard.metaMu.Lock()
	unchanged := g.guard.unchangedLocked(key, snap)
	g.guard.metaMu.Unlock()

	var result ByteView
	var err error
	if unchanged {
		if serr := g.store.Set(key, loaded, g.ttl); serr != nil {
			err = translateStoreError(serr)
		} else {
			result = loaded
		}
	} else {
		// The key was mutated, deleted or cleared while loading. Do not write
		// the loaded value back; prefer a newer cached value if one exists.
		if raw, ok := g.store.Get(key); ok {
			bv, ok := raw.(ByteView)
			if !ok {
				err = unexpectedStoredValue(raw)
			} else {
				result = bv
			}
		} else {
			result = loaded
		}
	}

	stripe.Unlock()
	g.clearMu.RUnlock()
	return result, err
}

// Set stores value using the group's default TTL. The input slice is copied.
func (g *Group) Set(ctx context.Context, key string, value []byte) error {
	return g.set(ctx, key, value, g.ttl)
}

// SetWithTTL stores value with an explicit TTL. A zero TTL means no expiry.
func (g *Group) SetWithTTL(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return g.set(ctx, key, value, ttl)
}

func (g *Group) set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if g.closed.Load() {
		return ErrGroupClosed
	}
	if key == "" {
		return ErrKeyRequired
	}
	if ttl < 0 {
		return ErrInvalidTTL
	}
	ctx = normalizeContext(ctx)

	g.lifeMu.RLock()
	defer g.lifeMu.RUnlock()
	if g.closed.Load() {
		return ErrGroupClosed
	}
	if addr, remote := g.remoteOwner(key); remote {
		g.stats.forwards.Add(1)
		payload := cloneBytes(value)
		if err := g.router.peerSet(ctx, addr, g.name, key, payload, ttl); err != nil {
			g.stats.forwardErrors.Add(1)
			return err
		}
		return nil
	}
	return g.setLocal(key, value, ttl)
}

// setOwn is the owner-side local path used by RPC handlers. It never routes.
func (g *Group) setOwn(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if g.closed.Load() {
		return ErrGroupClosed
	}
	if key == "" {
		return ErrKeyRequired
	}
	if ttl < 0 {
		return ErrInvalidTTL
	}
	ctx = normalizeContext(ctx)

	g.lifeMu.RLock()
	defer g.lifeMu.RUnlock()
	if g.closed.Load() {
		return ErrGroupClosed
	}
	return g.setLocal(key, value, ttl)
}

// setLocal writes to the local store. Caller must hold lifeMu.RLock and have
// checked closed/key/ttl.
func (g *Group) setLocal(key string, value []byte, ttl time.Duration) error {
	bv := NewByteView(value)

	g.clearMu.RLock()
	stripe := g.stripeFor(key)
	stripe.Lock()
	g.guard.mutation(key)
	err := g.store.Set(key, bv, ttl)
	stripe.Unlock()
	g.clearMu.RUnlock()

	if err != nil {
		return translateStoreError(err)
	}
	return nil
}

// Delete removes key from its owner's cache. Deleting a missing key is not an
// error.
func (g *Group) Delete(ctx context.Context, key string) error {
	if g.closed.Load() {
		return ErrGroupClosed
	}
	if key == "" {
		return ErrKeyRequired
	}
	ctx = normalizeContext(ctx)

	g.lifeMu.RLock()
	defer g.lifeMu.RUnlock()
	if g.closed.Load() {
		return ErrGroupClosed
	}
	if addr, remote := g.remoteOwner(key); remote {
		g.stats.forwards.Add(1)
		if err := g.router.peerDelete(ctx, addr, g.name, key); err != nil {
			g.stats.forwardErrors.Add(1)
			return err
		}
		return nil
	}
	return g.deleteLocal(key)
}

// deleteOwn is the owner-side local path used by RPC handlers. It never
// routes.
func (g *Group) deleteOwn(ctx context.Context, key string) error {
	if g.closed.Load() {
		return ErrGroupClosed
	}
	if key == "" {
		return ErrKeyRequired
	}
	ctx = normalizeContext(ctx)

	g.lifeMu.RLock()
	defer g.lifeMu.RUnlock()
	if g.closed.Load() {
		return ErrGroupClosed
	}
	return g.deleteLocal(key)
}

// deleteLocal removes key from the local store. Caller must hold
// lifeMu.RLock and have checked closed/key.
func (g *Group) deleteLocal(key string) error {
	g.clearMu.RLock()
	stripe := g.stripeFor(key)
	stripe.Lock()
	g.guard.mutation(key)
	g.store.Delete(key)
	stripe.Unlock()
	g.clearMu.RUnlock()
	return nil
}

// Clear removes all local entries. OnEvicted callbacks are queued by the
// store as usual. Clear on a closed Group is a no-op.
func (g *Group) Clear() {
	if g.closed.Load() {
		return
	}
	g.lifeMu.RLock()
	defer g.lifeMu.RUnlock()
	if g.closed.Load() {
		return
	}

	g.clearMu.Lock()
	g.guard.bumpEpoch()
	g.store.Clear()
	g.clearMu.Unlock()
}

// Stats returns a snapshot of group and store counters.
func (g *Group) Stats() Stats {
	ss := g.store.Stats()
	return Stats{
		Name:          g.name,
		Closed:        g.closed.Load(),
		Hits:          g.stats.hits.Load(),
		Misses:        g.stats.misses.Load(),
		Loads:         g.stats.loads.Load(),
		LoadErrors:    g.stats.loadErrors.Load(),
		LoadDuration:  time.Duration(g.stats.loadDuration.Load()),
		Forwards:      g.stats.forwards.Load(),
		ForwardErrors: g.stats.forwardErrors.Load(),
		Entries:       ss.Entries,
		Bytes:         ss.Bytes,
		MaxBytes:      ss.MaxBytes,
		Evictions:     ss.Evictions,
		Expirations:   ss.Expirations,
	}
}

// Close marks the group closed, cancels in-flight loads, waits for local
// operations to finish and closes the store (draining its callback queue).
// It is idempotent.
func (g *Group) Close() {
	g.closeMu.Lock()
	if g.closeStarted {
		done := g.closeDone
		g.closeMu.Unlock()
		if g.inCallback() {
			return
		}
		// Ensure the store's callback queue is drained even if the first
		// Close was initiated from inside a callback.
		g.store.Close()
		<-done
		return
	}
	g.closeStarted = true
	g.closed.Store(true)
	g.closeMu.Unlock()

	g.baseCancel()
	g.lifeMu.Lock()
	// No new public operations can start now. Wait for every detached load
	// goroutine to finish (baseCancel asks Getter to stop), and reject any
	// late-registered load.
	g.loadMu.Lock()
	g.loadsClosed = true
	for g.activeLoads > 0 {
		g.loadCond.Wait()
	}
	g.loadMu.Unlock()
	g.store.Close()
	g.lifeMu.Unlock()
	close(g.closeDone)
}

func (g *Group) inCallback() bool {
	gid := g.callbackGID.Load()
	return gid != 0 && gid == currentGoroutineID()
}

func unexpectedStoredValue(v store.Value) error {
	return fmt.Errorf("reachcache: unexpected stored value type %T", v)
}

func translateStoreError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, store.ErrClosed):
		return ErrGroupClosed
	case errors.Is(err, store.ErrInvalidTTL):
		return ErrInvalidTTL
	case errors.Is(err, store.ErrValueTooLarge):
		return fmt.Errorf("%w: %v", ErrValueTooLarge, err)
	case errors.Is(err, store.ErrInvalidConfig):
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	default:
		return fmt.Errorf("reachcache: store error: %w", err)
	}
}

// currentGoroutineID parses the current goroutine id from runtime.Stack. It is
// used only to detect Close called reentrantly from a store callback.
func currentGoroutineID() uint64 {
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
