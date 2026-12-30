package reachcache

import "time"

// Stats is a point-in-time snapshot of a Group's counters. Each field is read
// atomically, but fields are not guaranteed to come from the exact same
// instant.
type Stats struct {
	Name   string
	Closed bool

	Hits          uint64        // local cache hits
	Misses        uint64        // local cache misses
	Loads         uint64        // Getter executions
	LoadErrors    uint64        // Getter errors or panics
	LoadDuration  time.Duration // cumulative Getter time
	Forwards      uint64        // requests forwarded to remote owners (cluster mode)
	ForwardErrors uint64        // failed forwards (cluster mode)

	Entries     int    // non-expired entries
	Bytes       int64  // held bytes (key + value)
	MaxBytes    int64  // configured byte budget
	Evictions   uint64 // capacity evictions
	Expirations uint64 // TTL removals
}
