// Package store implements the byte-bounded local cache engine used by ReachCache v2.
//
// The engine shares locking, byte accounting, TTL handling, expiration and
// callback dispatch across all eviction policies. Each key exists at most once
// in the store regardless of policy.
package store

import (
	"errors"
	"log/slog"
	"time"
)

// Value is implemented by values stored in a Store. Len reports the payload
// size in bytes; it must be non-negative and stable for the lifetime of the
// stored value. Values must not be mutated after insertion.
type Value interface {
	Len() int
}

// Store is the local cache storage contract. Implementations must be safe for
// concurrent use.
type Store interface {
	Get(key string) (Value, bool)
	Set(key string, value Value, ttl time.Duration) error
	Delete(key string) bool
	Clear()
	Len() int
	Stats() Stats
	Close()
}

// Policy selects the eviction ordering used by the engine.
type Policy string

const (
	// PolicyLRU is the standard least-recently-used policy.
	PolicyLRU Policy = "lru"
	// PolicyLRU2 is the segmented LRU policy (probation + protected) that
	// resists scan pollution.
	PolicyLRU2 Policy = "lru2"
)

// Config holds policy parameters shared by the engine and callers (such as
// GroupConfig) that build options around it. Zero values select the defaults.
type Config struct {
	// Policy defaults to PolicyLRU2.
	Policy Policy
	// Buckets is the shard count: a power of two in [1,1024]; 0 means 16.
	Buckets int
	// ProtectedRatio is the LRU-2 protected queue byte target as a fraction of
	// the bucket byte budget. Valid range is (0,1); 0 means 0.8.
	ProtectedRatio float64
	// CleanupInterval is the background expiration sweep period; 0 means 1m.
	// Negative values are invalid.
	CleanupInterval time.Duration
	// OnEvicted, when non-nil, receives entries removed by capacity eviction,
	// Delete, Clear or expiration. It is delivered asynchronously and
	// serially on a dedicated goroutine, outside all store locks. Close does
	// not generate events; call Clear first if needed.
	OnEvicted func(key string, value Value)
	// Logger is optional; nil disables logging including callback panics.
	Logger *slog.Logger
}

// Options is the full set of parameters passed to New.
type Options struct {
	MaxBytes        int64
	Policy          Policy
	Buckets         int
	ProtectedRatio  float64
	CleanupInterval time.Duration
	OnEvicted       func(key string, value Value)
	Logger          *slog.Logger
}

// Stats is a point-in-time snapshot of store counters.
type Stats struct {
	// Entries is the number of non-expired entries.
	Entries int
	// Bytes is the byte usage currently held (key + value) including expired
	// entries not yet removed by lazy or background cleanup.
	Bytes    int64
	MaxBytes int64
	// Evictions counts entries removed to satisfy MaxBytes.
	Evictions uint64
	// Expirations counts entries removed because their TTL elapsed.
	Expirations uint64
}

var (
	// ErrClosed is returned by Set after Close.
	ErrClosed = errors.New("store: closed")
	// ErrNilValue is returned by Set when value is nil.
	ErrNilValue = errors.New("store: nil value")
	// ErrInvalidTTL is returned when a negative TTL is supplied.
	ErrInvalidTTL = errors.New("store: invalid ttl")
	// ErrValueTooLarge is returned when a single entry cannot fit MaxBytes.
	ErrValueTooLarge = errors.New("store: value exceeds max bytes")
	// ErrInvalidConfig is returned by New for invalid options.
	ErrInvalidConfig = errors.New("store: invalid config")
)

const (
	defaultBuckets         = 16
	maxBuckets             = 1024
	defaultProtectedRatio  = 0.8
	defaultCleanupInterval = time.Minute
)
