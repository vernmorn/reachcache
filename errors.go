package reachcache

import "errors"

var (
	ErrGroupClosed     = errors.New("reachcache: group is closed")
	ErrGroupNotFound   = errors.New("reachcache: group not found")
	ErrGroupExists     = errors.New("reachcache: group already exists")
	ErrKeyRequired     = errors.New("reachcache: key is required")
	ErrInvalidTTL      = errors.New("reachcache: invalid ttl")
	ErrValueTooLarge   = errors.New("reachcache: value exceeds max bytes")
	ErrNotFound        = errors.New("reachcache: key not found")
	ErrGetterPanic     = errors.New("reachcache: getter panicked")
	ErrPeerUnavailable = errors.New("reachcache: peer unavailable")
	ErrInvalidConfig   = errors.New("reachcache: invalid config")
)
