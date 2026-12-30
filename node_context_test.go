package reachcache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blockingCluster struct {
	a       *clusterNode
	b       *clusterNode
	started chan struct{}
	gate    *gate
	loads   *atomic.Int32
}

func startBlockingCluster(t *testing.T) *blockingCluster {
	t.Helper()
	started := make(chan struct{})
	gate := newGate()
	loads := &atomic.Int32{}
	var once sync.Once
	nodes := startCluster(t, 2, func(i int) GroupConfig {
		if i == 0 {
			return GroupConfig{
				Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
					return []byte("node-0:" + key), nil
				}),
			}
		}
		return GroupConfig{
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				loads.Add(1)
				once.Do(func() { close(started) })
				gate.wait()
				return []byte("node-1:" + key), nil
			}),
		}
	})
	// Release the blocker before node cleanup closes groups.
	t.Cleanup(gate.release)
	return &blockingCluster{a: nodes[0], b: nodes[1], started: started, gate: gate, loads: loads}
}

func TestNodeContextCancellationAndDeadline(t *testing.T) {
	t.Run("caller cancel", func(t *testing.T) {
		bc := startBlockingCluster(t)
		key := findKeyForNode(t, bc.a.node, bc.b.addr, "cancel")
		ctx, cancel := context.WithCancel(context.Background())
		resCh := make(chan getResult, 1)
		go func() {
			v, err := bc.a.group.Get(ctx, key)
			resCh <- getResult{view: v, err: err}
		}()
		waitClosed(t, bc.started, "remote getter start")
		cancel()
		res := waitResult(t, resCh)
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("canceled forwarded Get = %v, want context.Canceled", res.err)
		}
		// Detached load keeps warming the owner cache after the caller left.
		bc.gate.release()
		v, err := bc.a.group.Get(context.Background(), key)
		if err != nil || v.String() != "node-1:"+key {
			t.Fatalf("Get after canceled load = (%q, %v)", v.String(), err)
		}
		if bc.loads.Load() != 1 {
			t.Fatalf("owner getter calls = %d, want 1", bc.loads.Load())
		}
	})

	t.Run("caller deadline", func(t *testing.T) {
		bc := startBlockingCluster(t)
		key := findKeyForNode(t, bc.a.node, bc.b.addr, "deadline")
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		resCh := make(chan getResult, 1)
		go func() {
			v, err := bc.a.group.Get(ctx, key)
			resCh <- getResult{view: v, err: err}
		}()
		waitClosed(t, bc.started, "remote getter start")
		res := waitResult(t, resCh)
		if !errors.Is(res.err, context.DeadlineExceeded) {
			t.Fatalf("deadline forwarded Get = %v, want context.DeadlineExceeded", res.err)
		}
		bc.gate.release()
	})

	t.Run("default rpc timeout", func(t *testing.T) {
		addrA, addrB := freeAddr(t), freeAddr(t)
		resA := newTestResolver(addrA, addrB)
		resB := newTestResolver(addrA, addrB)
		started := make(chan struct{})
		bcGate := newGate()
		var once sync.Once

		cfgA := insecureNodeConfig(addrA, resA)
		cfgA.RPCTimeout = 40 * time.Millisecond
		nodeA, _ := mustStartNode(t, cfgA, GroupConfig{
			Name: "items", MaxBytes: 1 << 20,
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				return []byte("node-0:" + key), nil
			}),
		})
		_, _ = mustStartNode(t, insecureNodeConfig(addrB, resB), GroupConfig{
			Name: "items", MaxBytes: 1 << 20,
			Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				once.Do(func() { close(started) })
				bcGate.wait()
				return []byte("node-1:" + key), nil
			}),
		})
		t.Cleanup(bcGate.release)

		key := findKeyForNode(t, nodeA, addrB, "rpc-timeout")
		g := nodeA.groups["items"]
		resCh := make(chan getResult, 1)
		go func() {
			v, err := g.Get(context.Background(), key)
			resCh <- getResult{view: v, err: err}
		}()
		waitClosed(t, started, "remote getter start")
		res := waitResult(t, resCh)
		if !errors.Is(res.err, context.DeadlineExceeded) {
			t.Fatalf("Get with default RPCTimeout = %v, want context.DeadlineExceeded", res.err)
		}
		var pe *PeerError
		if !errors.As(res.err, &pe) {
			t.Fatalf("error %v is not *PeerError", res.err)
		}
		bcGate.release()
	})
}
