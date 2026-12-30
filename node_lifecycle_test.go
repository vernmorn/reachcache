package reachcache

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
)

func TestNodeCloseGracefulWaitsForInflightRPC(t *testing.T) {
	addrA, addrB := freeAddr(t), freeAddr(t)
	resA := newTestResolver(addrA, addrB)
	resB := newTestResolver(addrA, addrB)

	started := make(chan struct{})
	bcGate := newGate()
	var once sync.Once
	nodeA, _ := mustStartNode(t, insecureNodeConfig(addrA, resA), GroupConfig{
		Name: "items", MaxBytes: 1 << 20,
		Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
			return []byte("node-0:" + key), nil
		}),
	})
	nodeB, _ := mustStartNode(t, insecureNodeConfig(addrB, resB), GroupConfig{
		Name: "items", MaxBytes: 1 << 20,
		Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
			once.Do(func() { close(started) })
			bcGate.wait()
			return []byte("node-1:" + key), nil
		}),
	})
	t.Cleanup(bcGate.release)

	gA := nodeA.groups["items"]
	key := findKeyForNode(t, nodeA, addrB, "graceful")
	resCh := make(chan getResult, 1)
	go func() {
		v, err := gA.Get(context.Background(), key)
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "remote getter start")

	closeRes := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		closeRes <- nodeB.Close(ctx)
	}()
	select {
	case err := <-closeRes:
		t.Fatalf("Close returned before in-flight RPC finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	bcGate.release()
	res := waitResult(t, resCh)
	if res.err != nil || res.view.String() != "node-1:"+key {
		t.Fatalf("in-flight Get = (%q, %v), want success", res.view.String(), res.err)
	}
	select {
	case err := <-closeRes:
		if err != nil {
			t.Fatalf("graceful Close = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not finish")
	}

	_, register, deregister, closeCalls := resB.counts()
	if register != 1 || deregister != 1 || closeCalls != 1 {
		t.Fatalf("resolver counts register=%d deregister=%d close=%d, want 1/1/1", register, deregister, closeCalls)
	}
	if !nodeB.groups["items"].Stats().Closed {
		t.Fatal("group not closed after node Close")
	}

	// After B is gone, forwarding to it fails.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := gA.Get(ctx, findKeyForNode(t, nodeA, addrB, "after-close"))
	if err == nil {
		t.Fatal("Get to closed node succeeded")
	}
	var pe *PeerError
	if !errors.As(err, &pe) {
		t.Fatalf("error after peer close = %v (%T), want *PeerError", err, err)
	}
	if pe.Code != codes.Unavailable && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error after peer close code=%s err=%v", pe.Code, err)
	}
}

func TestNodeCloseTimeoutForcesStop(t *testing.T) {
	addrA, addrB := freeAddr(t), freeAddr(t)
	resA := newTestResolver(addrA, addrB)
	resB := newTestResolver(addrA, addrB)
	started := make(chan struct{})
	var once sync.Once

	nodeA, _ := mustStartNode(t, insecureNodeConfig(addrA, resA), GroupConfig{
		Name: "items", MaxBytes: 1 << 20,
		Getter: GetterFunc(func(_ context.Context, key string) ([]byte, error) {
			return []byte("node-0:" + key), nil
		}),
	})
	nodeB, _ := mustStartNode(t, insecureNodeConfig(addrB, resB), GroupConfig{
		Name: "items", MaxBytes: 1 << 20,
		Getter: GetterFunc(func(ctx context.Context, key string) ([]byte, error) {
			once.Do(func() { close(started) })
			<-ctx.Done()
			return nil, ctx.Err()
		}),
	})

	gA := nodeA.groups["items"]
	key := findKeyForNode(t, nodeA, addrB, "force-stop")
	resCh := make(chan getResult, 1)
	go func() {
		v, err := gA.Get(context.Background(), key)
		resCh <- getResult{view: v, err: err}
	}()
	waitClosed(t, started, "remote getter start")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := nodeB.Close(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("forced Close = %v, want context.DeadlineExceeded", err)
	}
	res := waitResult(t, resCh)
	if res.err == nil {
		t.Fatal("in-flight Get succeeded despite forced node stop")
	}
	if !nodeB.groups["items"].Stats().Closed {
		t.Fatal("group not closed after forced stop")
	}
}

func TestNodeCloseBeforeStartAndAfterStart(t *testing.T) {
	addr := freeAddr(t)
	res := newTestResolver(addr)
	n, err := NewNode(insecureNodeConfig(addr, res))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := n.Close(ctx); err != nil {
		t.Fatalf("Close before Start = %v", err)
	}
	if err := n.Close(ctx); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	if err := n.Start(ctx); !errors.Is(err, errNodeClosed) {
		t.Fatalf("Start after Close = %v, want errNodeClosed", err)
	}
	if _, err := n.NewGroup(GroupConfig{Name: "g", MaxBytes: 16}); !errors.Is(err, errNodeClosed) {
		t.Fatalf("NewGroup after Close = %v, want errNodeClosed", err)
	}
	_, register, _, closeCalls := res.counts()
	if register != 0 || closeCalls != 1 {
		t.Fatalf("resolver counts register=%d close=%d, want 0/1", register, closeCalls)
	}
}

func TestNodeDuplicateGroup(t *testing.T) {
	addr := freeAddr(t)
	res := newTestResolver(addr)
	n, _ := mustStartNode(t, insecureNodeConfig(addr, res))
	g1, err := n.NewGroup(GroupConfig{Name: "dup", MaxBytes: 128})
	if err != nil {
		t.Fatalf("first NewGroup: %v", err)
	}
	if err := g1.Set(context.Background(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := n.NewGroup(GroupConfig{Name: "dup", MaxBytes: 128}); !errors.Is(err, ErrGroupExists) {
		t.Fatalf("duplicate NewGroup = %v, want ErrGroupExists", err)
	}
	if v, err := g1.Get(context.Background(), "k"); err != nil || v.String() != "v" {
		t.Fatalf("existing group affected by duplicate: (%q, %v)", v.String(), err)
	}
}

func TestNodeStartRegisterFailureRollsBack(t *testing.T) {
	addr := freeAddr(t)
	res := newTestResolver(addr)
	res.registerErr = errors.New("registration denied")
	n, err := NewNode(insecureNodeConfig(addr, res))
	if err != nil {
		t.Fatal(err)
	}
	startCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = n.Start(startCtx)
	if err == nil || !strings.Contains(err.Error(), "registration denied") {
		t.Fatalf("Start = %v, want registration error", err)
	}
	// Failed Start can be followed by Close safely, and a second Start returns the same error.
	if err2 := n.Start(startCtx); !errors.Is(err2, err) {
		t.Fatalf("second Start = %v, want original error %v", err2, err)
	}
	closeCtx, ccancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer ccancel()
	if err := n.Close(closeCtx); err != nil {
		t.Fatalf("Close after failed Start = %v", err)
	}
	_, register, deregister, closeCalls := res.counts()
	if register != 1 || deregister != 0 || closeCalls != 1 {
		t.Fatalf("resolver counts register=%d deregister=%d close=%d", register, deregister, closeCalls)
	}
}

func TestNodeStartWatchFailureTimesOutAndRollsBack(t *testing.T) {
	addr := freeAddr(t)
	res := newTestResolver(addr)
	res.watchFailures = 1000
	n, err := NewNode(insecureNodeConfig(addr, res))
	if err != nil {
		t.Fatal(err)
	}
	startCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	err = n.Start(startCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Start with failing watch = %v, want context.DeadlineExceeded", err)
	}
	_, register, deregister, _ := res.counts()
	if register != 1 || deregister != 1 {
		t.Fatalf("resolver counts register=%d deregister=%d, want 1/1", register, deregister)
	}
	closeNodeQuietly(n)
	_, _, _, closeCalls := res.counts()
	if closeCalls != 1 {
		t.Fatalf("resolver Close calls = %d, want 1", closeCalls)
	}
}

func TestNodeStartRetriesWatchErrors(t *testing.T) {
	addr := freeAddr(t)
	res := newTestResolver(addr)
	res.watchFailures = 1
	n, _ := mustStartNode(t, insecureNodeConfig(addr, res), GroupConfig{Name: "items", MaxBytes: 1 << 20})
	watch, _, _, _ := res.counts()
	if watch < 2 {
		t.Fatalf("Watch calls = %d, want >= 2 after transient error", watch)
	}
	if owner, ok := n.ownerFor("k"); !ok || owner != addr {
		t.Fatalf("ownerFor = (%q, %v), want self", owner, ok)
	}
	// Repeated Start after a successful start is a no-op returning nil.
	if err := n.Start(context.Background()); err != nil {
		t.Fatalf("second Start = %v, want nil", err)
	}
}
