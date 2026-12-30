package reachcache

import "context"

// Resolver provides cluster membership snapshots to a Node.
type Resolver interface {
	// Watch returns a channel of complete membership snapshots (advertise
	// addresses). The first value must be the current full member set; each
	// later value is a new full snapshot. The channel is closed when ctx is
	// canceled or Close is called. The caller retries when Watch fails or the
	// channel closes unexpectedly.
	Watch(ctx context.Context, service string) (<-chan []string, error)
	// Close releases resolver resources. It must be idempotent.
	Close() error
}

// Registrar is optionally implemented by a Resolver that also manages this
// node's registration and lease.
type Registrar interface {
	// Register advertises addr under service and keeps the registration
	// alive until Deregister or ctx cancellation. Returning nil means the
	// node is visible to discovery.
	Register(ctx context.Context, service, addr string) error
	// Deregister removes the registration. It is idempotent.
	Deregister(ctx context.Context, service, addr string) error
}
