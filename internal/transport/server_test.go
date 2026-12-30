package transport

import (
	"context"
	"net"
	"testing"

	"github.com/vernmorn/reachcache/internal/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestServerAuthAndHealthExemption(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(ServerConfig{
		ServiceName:     "svc",
		AuthToken:       "secret",
		MaxMessageBytes: 1 << 20,
	}, &proto.UnimplementedReachCacheServer{})
	if err != nil {
		t.Fatal(err)
	}
	srv.SetServing(true)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx := context.Background()

	// Health checks are exempt from token authentication.
	health := healthpb.NewHealthClient(conn)
	resp, err := health.Check(ctx, &healthpb.HealthCheckRequest{Service: "svc"})
	if err != nil {
		t.Fatalf("health check failed without token: %v", err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health status = %v, want SERVING", resp.GetStatus())
	}

	client := proto.NewReachCacheClient(conn)
	req := &proto.GetRequest{Group: "g", Key: "k"}

	// Missing token is rejected before reaching the handler.
	if _, err := client.Get(ctx, req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing token code = %v, want Unauthenticated (err=%v)", status.Code(err), err)
	}
	badCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer wrong")
	if _, err := client.Get(badCtx, req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong token code = %v, want Unauthenticated", status.Code(err))
	}

	// Correct token passes the interceptor and reaches the unimplemented service.
	goodCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer secret")
	if _, err := client.Get(goodCtx, req); status.Code(err) != codes.Unimplemented {
		t.Fatalf("valid token code = %v, want Unimplemented (err=%v)", status.Code(err), err)
	}
}
