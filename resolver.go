package reachcache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/vernmorn/reachcache/internal/discovery"
)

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

// EtcdTLSConfig configures TLS for the etcd client. CAFile/CertFile/KeyFile
// are optional depending on the etcd deployment; a client cert and key must
// be provided together.
type EtcdTLSConfig struct {
	CAFile     string
	CertFile   string
	KeyFile    string
	ServerName string
}

// EtcdResolverConfig configures an EtcdResolver. Secure mode is the default:
// either TLS must be configured or AllowInsecure must be explicitly set.
type EtcdResolverConfig struct {
	Endpoints     []string      // required
	DialTimeout   time.Duration // 0 -> 5s
	TLS           *EtcdTLSConfig
	Username      string // Username and Password must be provided together
	Password      string
	AllowInsecure bool          // explicitly allow plaintext etcd
	LeaseTTL      time.Duration // 0 -> 15s
	Logger        *slog.Logger  // optional
}

// EtcdResolver implements Resolver and Registrar backed by etcd.
type EtcdResolver struct {
	inner *discovery.Etcd
}

// NewEtcdResolver validates cfg and creates an etcd-backed resolver. It does
// not perform etcd I/O until Watch/Register are called.
func NewEtcdResolver(cfg EtcdResolverConfig) (*EtcdResolver, error) {
	in := discovery.EtcdConfig{
		Endpoints:     append([]string(nil), cfg.Endpoints...),
		DialTimeout:   cfg.DialTimeout,
		Username:      cfg.Username,
		Password:      cfg.Password,
		AllowInsecure: cfg.AllowInsecure,
		LeaseTTL:      cfg.LeaseTTL,
		Logger:        cfg.Logger,
	}
	if cfg.TLS != nil {
		in.TLS = &discovery.TLSConfig{
			CAFile:     cfg.TLS.CAFile,
			CertFile:   cfg.TLS.CertFile,
			KeyFile:    cfg.TLS.KeyFile,
			ServerName: cfg.TLS.ServerName,
		}
	}
	inner, err := discovery.NewEtcd(in)
	if err != nil {
		if errors.Is(err, discovery.ErrInvalidConfig) {
			return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
		}
		return nil, fmt.Errorf("reachcache: create etcd resolver: %w", err)
	}
	return &EtcdResolver{inner: inner}, nil
}

// Watch implements Resolver.
func (r *EtcdResolver) Watch(ctx context.Context, service string) (<-chan []string, error) {
	return r.inner.Watch(ctx, service)
}

// Register implements Registrar.
func (r *EtcdResolver) Register(ctx context.Context, service, addr string) error {
	return r.inner.Register(ctx, service, addr)
}

// Deregister implements Registrar.
func (r *EtcdResolver) Deregister(ctx context.Context, service, addr string) error {
	return r.inner.Deregister(ctx, service, addr)
}

// Close implements Resolver. It is idempotent.
func (r *EtcdResolver) Close() error {
	return r.inner.Close()
}
