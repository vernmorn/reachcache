// Package transport implements the gRPC server, client connection pool,
// TLS/token security and interceptors used for node-to-node communication.
package transport

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"fmt"
	"net"
	"strings"

	"github.com/vernmorn/reachcache/internal/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TLSServerConfig holds the server certificate files.
type TLSServerConfig struct {
	CertFile string
	KeyFile  string
}

// ServerConfig configures a transport gRPC server.
type ServerConfig struct {
	ServiceName     string
	TLS             *TLSServerConfig
	AuthToken       string
	MaxMessageBytes int
}

// Server wraps a grpc.Server with the ReachCache service, health service and
// optional TLS/token security.
type Server struct {
	grpc    *grpc.Server
	health  *health.Server
	service string
}

// NewServer creates the gRPC server and registers the ReachCache and health
// services. The named health status starts as NOT_SERVING until SetServing is
// called.
func NewServer(cfg ServerConfig, impl proto.ReachCacheServer) (*Server, error) {
	maxBytes := cfg.MaxMessageBytes
	if maxBytes <= 0 {
		maxBytes = 4 << 20
	}

	var opts []grpc.ServerOption
	opts = append(opts,
		grpc.MaxRecvMsgSize(maxBytes),
		grpc.MaxSendMsgSize(maxBytes),
	)
	if cfg.TLS != nil {
		creds, err := serverCredentials(cfg.TLS)
		if err != nil {
			return nil, fmt.Errorf("load server TLS credentials: %w", err)
		}
		opts = append(opts, grpc.Creds(creds))
	}
	if cfg.AuthToken != "" {
		opts = append(opts, grpc.UnaryInterceptor(authInterceptor(cfg.AuthToken)))
	}

	srv := grpc.NewServer(opts...)
	healthSrv := health.NewServer()
	healthpb.RegisterHealthServer(srv, healthSrv)
	if cfg.ServiceName != "" {
		healthSrv.SetServingStatus(cfg.ServiceName, healthpb.HealthCheckResponse_NOT_SERVING)
	}
	proto.RegisterReachCacheServer(srv, impl)

	return &Server{grpc: srv, health: healthSrv, service: cfg.ServiceName}, nil
}

// Serve blocks serving on lis until the server stops.
func (s *Server) Serve(lis net.Listener) error {
	return s.grpc.Serve(lis)
}

// GracefulStop stops accepting new RPCs and waits for in-flight RPCs.
func (s *Server) GracefulStop() { s.grpc.GracefulStop() }

// Stop forcefully stops the server and closes its connections.
func (s *Server) Stop() { s.grpc.Stop() }

// SetServing updates the named health service status.
func (s *Server) SetServing(serving bool) {
	if s.service == "" {
		return
	}
	state := healthpb.HealthCheckResponse_NOT_SERVING
	if serving {
		state = healthpb.HealthCheckResponse_SERVING
	}
	s.health.SetServingStatus(s.service, state)
}

func serverCredentials(cfg *TLSServerConfig) (credentials.TransportCredentials, error) {
	cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load key pair: %w", err)
	}
	return credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}), nil
}

// authInterceptor enforces bearer-token authentication except for the
// standard gRPC health service.
func authInterceptor(token string) grpc.UnaryServerInterceptor {
	want := []byte(token)
	const prefix = "Bearer "
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		values := md.Get("authorization")
		if len(values) == 0 {
			return nil, status.Error(codes.Unauthenticated, "missing token")
		}
		got := values[0]
		if len(got) <= len(prefix) || got[:len(prefix)] != prefix ||
			subtle.ConstantTimeCompare([]byte(got[len(prefix):]), want) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid token")
		}
		return handler(ctx, req)
	}
}
