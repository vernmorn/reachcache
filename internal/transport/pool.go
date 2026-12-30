package transport

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"

	"github.com/vernmorn/reachcache/internal/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// TLSClientConfig configures client-side TLS verification. An empty CAFile
// uses the system root pool; an empty ServerName is derived from the target
// address host.
type TLSClientConfig struct {
	CAFile     string
	ServerName string
}

// ClientConfig configures the client connection pool.
type ClientConfig struct {
	TLS             *TLSClientConfig
	AuthToken       string
	MaxMessageBytes int
}

var errPoolClosed = errors.New("transport: client pool is closed")

// Pool manages lazily-created gRPC client connections keyed by address.
type Pool struct {
	cfg ClientConfig

	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn
	closed bool
}

// NewPool creates an empty client pool.
func NewPool(cfg ClientConfig) *Pool {
	if cfg.MaxMessageBytes <= 0 {
		cfg.MaxMessageBytes = 4 << 20
	}
	return &Pool{
		cfg:   cfg,
		conns: make(map[string]*grpc.ClientConn),
	}
}

// Client returns a ReachCache client for addr, creating and caching the
// underlying connection on first use.
func (p *Pool) Client(addr string) (proto.ReachCacheClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errPoolClosed
	}
	if conn, ok := p.conns[addr]; ok {
		return proto.NewReachCacheClient(conn), nil
	}

	opts, err := p.dialOptions(addr)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("create grpc client for %s: %w", addr, err)
	}
	p.conns[addr] = conn
	return proto.NewReachCacheClient(conn), nil
}

func (p *Pool) dialOptions(addr string) ([]grpc.DialOption, error) {
	var transportCreds credentials.TransportCredentials
	if p.cfg.TLS != nil {
		creds, err := clientCredentials(*p.cfg.TLS, addr)
		if err != nil {
			return nil, err
		}
		transportCreds = creds
	} else {
		transportCreds = insecure.NewCredentials()
	}

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(transportCreds),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(p.cfg.MaxMessageBytes),
			grpc.MaxCallSendMsgSize(p.cfg.MaxMessageBytes),
		),
	}
	if p.cfg.AuthToken != "" {
		opts = append(opts, grpc.WithPerRPCCredentials(tokenCredentials{token: p.cfg.AuthToken}))
	}
	return opts, nil
}

// Remove closes and forgets the connection for addr, if any.
func (p *Pool) Remove(addr string) {
	p.mu.Lock()
	conn := p.conns[addr]
	delete(p.conns, addr)
	p.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

// Close closes all connections and rejects further Client calls. It is
// idempotent.
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()

	var firstErr error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func clientCredentials(cfg TLSClientConfig, addr string) (credentials.TransportCredentials, error) {
	serverName := cfg.ServerName
	if serverName == "" {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("derive server name from %q: %w", addr, err)
		}
		serverName = host
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
	}
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("parse CA certificate: no valid PEM certificates")
		}
		tlsCfg.RootCAs = pool
	}
	return credentials.NewTLS(tlsCfg), nil
}

type tokenCredentials struct {
	token string
}

func (t tokenCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + t.token}, nil
}

// RequireTransportSecurity is false so the token also works in explicit
// insecure development mode; production configurations require TLS at the
// Node validation layer.
func (t tokenCredentials) RequireTransportSecurity() bool { return false }
