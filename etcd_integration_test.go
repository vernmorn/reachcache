package reachcache

import (
	"context"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// TestEtcdResolverIntegration runs against a real etcd when
// REACHCACHE_ETCD_TEST=1. Endpoints default to 127.0.0.1:2379 and can be
// overridden with REACHCACHE_ETCD_ENDPOINTS (comma-separated).
func TestEtcdResolverIntegration(t *testing.T) {
	if os.Getenv("REACHCACHE_ETCD_TEST") != "1" {
		t.Skip("set REACHCACHE_ETCD_TEST=1 and start etcd to run integration tests")
	}
	endpointsEnv := os.Getenv("REACHCACHE_ETCD_ENDPOINTS")
	if endpointsEnv == "" {
		endpointsEnv = "127.0.0.1:2379"
	}
	endpoints := strings.Split(endpointsEnv, ",")

	res, err := NewEtcdResolver(EtcdResolverConfig{
		Endpoints:     endpoints,
		AllowInsecure: true,
		DialTimeout:   3 * time.Second,
		LeaseTTL:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewEtcdResolver: %v", err)
	}
	t.Cleanup(func() { _ = res.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	service := "rc-it-" + itoaUnixNano(time.Now().UnixNano())

	ch, err := res.Watch(ctx, service)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	if snap := waitSnapshot(t, ctx, ch, func([]string) bool { return true }); len(snap) != 0 {
		t.Fatalf("initial snapshot = %v, want empty", snap)
	}

	const addr1 = "10.0.0.1:8001"
	const addr2 = "10.0.0.2:8002"
	const addr3 = "10.0.0.3:8003"
	const addrOther = "10.0.0.9:8009"
	otherSvc := service + "-admin"
	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanCancel()
		_ = res.Deregister(cleanCtx, service, addr1)
		_ = res.Deregister(cleanCtx, service, addr2)
		_ = res.Deregister(cleanCtx, service, addr3)
		_ = res.Deregister(cleanCtx, otherSvc, addrOther)
	})

	if err := res.Register(ctx, service, addr1); err != nil {
		t.Fatalf("Register addr1: %v", err)
	}
	waitSnapshot(t, ctx, ch, func(snap []string) bool { return reflect.DeepEqual(snap, []string{addr1}) })

	// Registering under a service with a shared prefix must not leak in.
	if err := res.Register(ctx, otherSvc, addrOther); err != nil {
		t.Fatalf("Register other service: %v", err)
	}
	if err := res.Register(ctx, service, addr2); err != nil {
		t.Fatalf("Register addr2: %v", err)
	}
	waitSnapshot(t, ctx, ch, func(snap []string) bool {
		return reflect.DeepEqual(snap, []string{addr1, addr2})
	})

	if err := res.Deregister(ctx, service, addr1); err != nil {
		t.Fatalf("Deregister addr1: %v", err)
	}
	waitSnapshot(t, ctx, ch, func(snap []string) bool {
		return reflect.DeepEqual(snap, []string{addr2})
	})

	// Updates to another service must not reach this service's watcher.
	if err := res.Register(ctx, service, addr3); err != nil {
		t.Fatalf("Register addr3: %v", err)
	}
	snap := waitSnapshot(t, ctx, ch, func(snap []string) bool {
		return reflect.DeepEqual(snap, []string{addr2, addr3})
	})
	for _, a := range snap {
		if a == addrOther {
			t.Fatalf("snapshot leaked member from other service: %v", snap)
		}
	}
	sort.Strings(snap)

	if err := res.Deregister(ctx, service, addr2); err != nil {
		t.Fatalf("Deregister addr2: %v", err)
	}
	if err := res.Deregister(ctx, service, addr3); err != nil {
		t.Fatalf("Deregister addr3: %v", err)
	}
	waitSnapshot(t, ctx, ch, func(snap []string) bool { return len(snap) == 0 })
}

func waitSnapshot(t *testing.T, ctx context.Context, ch <-chan []string, pred func([]string) bool) []string {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case snap, ok := <-ch:
			if !ok {
				t.Fatal("snapshot channel closed unexpectedly")
			}
			if pred(snap) {
				return snap
			}
		case <-ctx.Done():
			t.Fatalf("context done waiting for snapshot: %v", ctx.Err())
		case <-deadline.C:
			t.Fatal("timed out waiting for expected snapshot")
		}
	}
}

func itoaUnixNano(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
