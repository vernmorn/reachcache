package reachcache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vernmorn/reachcache/internal/proto"
	"github.com/vernmorn/reachcache/internal/ring"
	"github.com/vernmorn/reachcache/internal/transport"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultMaxMessageBytes = 4 << 20
	defaultRPCTimeout      = 5 * time.Second
	discoveryMinBackoff    = 100 * time.Millisecond
	discoveryMaxBackoff    = 5 * time.Second
)

var errNodeClosed = errors.New("reachcache: node is closed")

// TLSConfig configures node-to-node TLS. CertFile/KeyFile are used for this
// node's server; CAFile/ServerName are used when connecting to peers.
type TLSConfig struct {
	CertFile   string
	KeyFile    string
	CAFile     string
	ServerName string
}

// NodeConfig configures a cluster node. Secure mode (the default) requires
// both TLS and AuthToken; setting AllowInsecure explicitly permits plaintext
// and/or missing authentication for development.
type NodeConfig struct {
	ServiceName     string
	ListenAddr      string
	AdvertiseAddr   string
	Discovery       Resolver
	TLS             *TLSConfig
	AuthToken       string
	AllowInsecure   bool
	MaxMessageBytes int
	RPCTimeout      time.Duration
	Logger          *slog.Logger
}

type nodeState uint8

const (
	nodeNew nodeState = iota
	nodeStarting
	nodeRunning
	nodeFailed
	nodeClosed
)

// Node is a cluster member: it owns the gRPC server, peer client pool,
// deterministic hash ring and the table of groups exposed to remote nodes.
type Node struct {
	proto.UnimplementedReachCacheServer

	cfg        NodeConfig
	logger     *slog.Logger
	rpcTimeout time.Duration

	ringPtr atomic.Pointer[ring.Ring]
	pool    *transport.Pool
	srv     *transport.Server

	groupsMu sync.RWMutex
	groups   map[string]*Group

	lifeCtx    context.Context
	lifeCancel context.CancelFunc

	startMu    sync.Mutex
	state      nodeState
	startErr   error
	listener   net.Listener
	serveDone  chan struct{}
	registered bool
	watchDone  chan struct{}

	closeMu      sync.Mutex
	closeStarted bool
	closeDone    chan struct{}
	closeErr     error
}

// NewNode validates cfg and assembles the node's components. It performs no
// network I/O; call Start to listen, register and begin serving.
func NewNode(cfg NodeConfig) (*Node, error) {
	cfg, err := normalizeNodeConfig(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.AllowInsecure && cfg.Logger != nil {
		cfg.Logger.Warn("reachcache: insecure mode enabled; plaintext and missing authentication are allowed",
			"service", cfg.ServiceName)
	}

	lifeCtx, lifeCancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:        cfg,
		logger:     cfg.Logger,
		rpcTimeout: cfg.RPCTimeout,
		groups:     make(map[string]*Group),
		lifeCtx:    lifeCtx,
		lifeCancel: lifeCancel,
		closeDone:  make(chan struct{}),
	}
	n.ringPtr.Store(ring.Build([]string{cfg.AdvertiseAddr}))

	var serverTLS *transport.TLSServerConfig
	var clientTLS *transport.TLSClientConfig
	if cfg.TLS != nil {
		serverTLS = &transport.TLSServerConfig{CertFile: cfg.TLS.CertFile, KeyFile: cfg.TLS.KeyFile}
		clientTLS = &transport.TLSClientConfig{CAFile: cfg.TLS.CAFile, ServerName: cfg.TLS.ServerName}
	}

	srv, err := transport.NewServer(transport.ServerConfig{
		ServiceName:     cfg.ServiceName,
		TLS:             serverTLS,
		AuthToken:       cfg.AuthToken,
		MaxMessageBytes: cfg.MaxMessageBytes,
	}, n)
	if err != nil {
		lifeCancel()
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	n.srv = srv
	n.pool = transport.NewPool(transport.ClientConfig{
		TLS:             clientTLS,
		AuthToken:       cfg.AuthToken,
		MaxMessageBytes: cfg.MaxMessageBytes,
	})
	return n, nil
}

func normalizeNodeConfig(cfg NodeConfig) (NodeConfig, error) {
	if !validGroupName(cfg.ServiceName) {
		return cfg, fmt.Errorf("%w: ServiceName %q must match [A-Za-z0-9._-]{1,128}", ErrInvalidConfig, cfg.ServiceName)
	}
	if _, port, err := net.SplitHostPort(cfg.ListenAddr); err != nil || port == "" {
		return cfg, fmt.Errorf("%w: ListenAddr %q must be host:port", ErrInvalidConfig, cfg.ListenAddr)
	}
	host, port, err := net.SplitHostPort(cfg.AdvertiseAddr)
	if err != nil || host == "" || port == "" {
		return cfg, fmt.Errorf("%w: AdvertiseAddr %q must be host:port", ErrInvalidConfig, cfg.AdvertiseAddr)
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return cfg, fmt.Errorf("%w: AdvertiseAddr %q must use a numeric port in [1,65535]", ErrInvalidConfig, cfg.AdvertiseAddr)
	}
	if cfg.Discovery == nil {
		return cfg, fmt.Errorf("%w: Discovery is required", ErrInvalidConfig)
	}
	if !cfg.AllowInsecure && (cfg.TLS == nil || cfg.AuthToken == "") {
		return cfg, fmt.Errorf("%w: secure mode requires TLS and AuthToken (set AllowInsecure for development)", ErrInvalidConfig)
	}
	if cfg.TLS != nil && (cfg.TLS.CertFile == "" || cfg.TLS.KeyFile == "") {
		return cfg, fmt.Errorf("%w: TLS requires CertFile and KeyFile", ErrInvalidConfig)
	}
	if cfg.MaxMessageBytes == 0 {
		cfg.MaxMessageBytes = defaultMaxMessageBytes
	} else if cfg.MaxMessageBytes < 0 {
		return cfg, fmt.Errorf("%w: MaxMessageBytes must not be negative", ErrInvalidConfig)
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = defaultRPCTimeout
	} else if cfg.RPCTimeout < 0 {
		return cfg, fmt.Errorf("%w: RPCTimeout must not be negative", ErrInvalidConfig)
	}
	return cfg, nil
}

// NewGroup creates a Group bound to this node and registers it for RPC lookup.
// Duplicate names return ErrGroupExists.
func (n *Node) NewGroup(cfg GroupConfig) (*Group, error) {
	if n.lifeCtx.Err() != nil {
		return nil, errNodeClosed
	}
	g, err := newGroup(cfg, n)
	if err != nil {
		return nil, err
	}
	n.groupsMu.Lock()
	if _, exists := n.groups[cfg.Name]; exists {
		n.groupsMu.Unlock()
		g.Close()
		return nil, fmt.Errorf("%w: group %q", ErrGroupExists, cfg.Name)
	}
	n.groups[cfg.Name] = g
	n.groupsMu.Unlock()
	return g, nil
}

// Start listens on ListenAddr, registers with the discovery backend (when it
// implements Registrar), starts watching membership and serves gRPC. It
// returns once the first membership snapshot is applied.
func (n *Node) Start(ctx context.Context) error {
	ctx = normalizeContext(ctx)

	n.startMu.Lock()
	switch n.state {
	case nodeRunning:
		n.startMu.Unlock()
		return nil
	case nodeFailed:
		err := n.startErr
		n.startMu.Unlock()
		return err
	case nodeClosed:
		n.startMu.Unlock()
		return errNodeClosed
	case nodeStarting:
		n.startMu.Unlock()
		return errors.New("reachcache: node start already in progress")
	}
	n.state = nodeStarting
	n.startMu.Unlock()

	if err := n.start(ctx); err != nil {
		n.rollbackStart()
		n.startMu.Lock()
		n.state = nodeFailed
		n.startErr = err
		n.startMu.Unlock()
		return err
	}

	n.startMu.Lock()
	if n.state == nodeClosed {
		n.startMu.Unlock()
		return errNodeClosed
	}
	n.state = nodeRunning
	n.startMu.Unlock()
	return nil
}

func (n *Node) start(ctx context.Context) error {
	lis, err := net.Listen("tcp", n.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", n.cfg.ListenAddr, err)
	}

	serveDone := make(chan struct{})
	n.startMu.Lock()
	n.listener = lis
	n.serveDone = serveDone
	n.startMu.Unlock()

	go func() {
		defer close(serveDone)
		if err := n.srv.Serve(lis); err != nil {
			n.logWarn("reachcache: grpc serve stopped", "service", n.cfg.ServiceName, "error", err)
		}
	}()

	if reg, ok := n.cfg.Discovery.(Registrar); ok {
		if err := reg.Register(ctx, n.cfg.ServiceName, n.cfg.AdvertiseAddr); err != nil {
			return fmt.Errorf("register service: %w", err)
		}
		n.startMu.Lock()
		n.registered = true
		n.startMu.Unlock()
	}

	first := make(chan struct{})
	watchDone := make(chan struct{})
	n.startMu.Lock()
	n.watchDone = watchDone
	n.startMu.Unlock()
	go n.discoveryLoop(n.lifeCtx, first, watchDone)

	select {
	case <-first:
	case <-ctx.Done():
		return fmt.Errorf("wait initial membership: %w", ctx.Err())
	case <-n.lifeCtx.Done():
		return errNodeClosed
	}

	n.srv.SetServing(true)
	return nil
}

func (n *Node) rollbackStart() {
	n.lifeCancel()

	n.startMu.Lock()
	lis := n.listener
	n.listener = nil
	serveDone := n.serveDone
	n.serveDone = nil
	registered := n.registered
	n.registered = false
	watchDone := n.watchDone
	n.watchDone = nil
	n.startMu.Unlock()

	if registered {
		if reg, ok := n.cfg.Discovery.(Registrar); ok {
			dctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := reg.Deregister(dctx, n.cfg.ServiceName, n.cfg.AdvertiseAddr); err != nil {
				n.logWarn("reachcache: deregister during start rollback failed", "error", err)
			}
			cancel()
		}
	}
	if lis != nil {
		n.srv.Stop()
		if serveDone != nil {
			<-serveDone
		}
	}
	if watchDone != nil {
		<-watchDone
	}
}

func (n *Node) discoveryLoop(ctx context.Context, first chan struct{}, done chan struct{}) {
	defer close(done)
	var once sync.Once
	signalFirst := func() { once.Do(func() { close(first) }) }
	backoff := discoveryMinBackoff

	for {
		if ctx.Err() != nil {
			return
		}
		ch, err := n.cfg.Discovery.Watch(ctx, n.cfg.ServiceName)
		if err == nil && ch == nil {
			err = errors.New("resolver returned nil channel")
		}
		if err != nil {
			n.logWarn("reachcache: discovery watch failed", "service", n.cfg.ServiceName, "error", err)
			if !sleepContext(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		backoff = discoveryMinBackoff

		reconnect := false
		for !reconnect {
			select {
			case <-ctx.Done():
				return
			case members, ok := <-ch:
				if !ok {
					if ctx.Err() != nil {
						return
					}
					n.logWarn("reachcache: discovery snapshot channel closed", "service", n.cfg.ServiceName)
					reconnect = true
					continue
				}
				n.applyMembers(members)
				signalFirst()
			}
		}

		if !sleepContext(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

func nextBackoff(d time.Duration) time.Duration {
	d *= 2
	if d > discoveryMaxBackoff {
		return discoveryMaxBackoff
	}
	return d
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (n *Node) logWarn(msg string, args ...any) {
	if n.logger != nil {
		n.logger.Warn(msg, args...)
	}
}

// applyMembers rebuilds the immutable ring snapshot from a membership
// snapshot, always including this node itself.
func (n *Node) applyMembers(members []string) {
	unique := make(map[string]struct{}, len(members)+1)
	unique[n.cfg.AdvertiseAddr] = struct{}{}
	for _, m := range members {
		if m != "" {
			unique[m] = struct{}{}
		}
	}
	all := make([]string, 0, len(unique))
	for m := range unique {
		all = append(all, m)
	}
	n.ringPtr.Store(ring.Build(all))
}

// --- groupRouter implementation ---

func (n *Node) localAddr() string { return n.cfg.AdvertiseAddr }

func (n *Node) ownerFor(key string) (string, bool) {
	r := n.ringPtr.Load()
	if r == nil {
		return "", false
	}
	addr := r.Owner(key)
	if addr == "" {
		return "", false
	}
	return addr, true
}

func (n *Node) rpcContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, n.rpcTimeout)
}

func (n *Node) peerGet(ctx context.Context, addr, group, key string) ([]byte, error) {
	client, err := n.pool.Client(addr)
	if err != nil {
		return nil, peerClientError("get", addr, group, key, err)
	}
	callCtx, cancel := n.rpcContext(ctx)
	defer cancel()
	resp, err := client.Get(callCtx, &proto.GetRequest{Group: group, Key: key})
	if err != nil {
		return nil, mapPeerError("get", addr, group, key, ctx, err)
	}
	return resp.GetValue(), nil
}

func (n *Node) peerSet(ctx context.Context, addr, group, key string, value []byte, ttl time.Duration) error {
	client, err := n.pool.Client(addr)
	if err != nil {
		return peerClientError("set", addr, group, key, err)
	}
	callCtx, cancel := n.rpcContext(ctx)
	defer cancel()
	_, err = client.Set(callCtx, &proto.SetRequest{
		Group: group,
		Key:   key,
		Value: value,
		TtlNs: int64(ttl),
	})
	if err != nil {
		return mapPeerError("set", addr, group, key, ctx, err)
	}
	return nil
}

func (n *Node) peerDelete(ctx context.Context, addr, group, key string) error {
	client, err := n.pool.Client(addr)
	if err != nil {
		return peerClientError("delete", addr, group, key, err)
	}
	callCtx, cancel := n.rpcContext(ctx)
	defer cancel()
	_, err = client.Delete(callCtx, &proto.DeleteRequest{Group: group, Key: key})
	if err != nil {
		return mapPeerError("delete", addr, group, key, ctx, err)
	}
	return nil
}

// --- proto.ReachCacheServer implementation (owner-side, never forwards) ---

func (n *Node) lookupGroup(name string) (*Group, error) {
	if name == "" || !validGroupName(name) {
		return nil, statusError(codes.InvalidArgument, reasonInvalidConfig, "invalid group name")
	}
	n.groupsMu.RLock()
	g := n.groups[name]
	n.groupsMu.RUnlock()
	if g == nil {
		return nil, statusError(codes.NotFound, reasonGroupNotFound, "group not found")
	}
	return g, nil
}

func (n *Node) localErrorStatus(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return status.FromContextError(ctx.Err()).Err()
	}
	switch {
	case errors.Is(err, ErrKeyRequired):
		return statusError(codes.InvalidArgument, reasonKeyRequired, "key is required")
	case errors.Is(err, ErrInvalidTTL):
		return statusError(codes.InvalidArgument, reasonInvalidTTL, "ttl must not be negative")
	case errors.Is(err, ErrInvalidConfig):
		return statusError(codes.InvalidArgument, reasonInvalidConfig, "invalid argument")
	case errors.Is(err, ErrValueTooLarge):
		return statusError(codes.InvalidArgument, reasonValueTooLarge, "value exceeds max bytes")
	case errors.Is(err, ErrGroupClosed):
		return statusError(codes.FailedPrecondition, reasonGroupClosed, "group is closed")
	case errors.Is(err, ErrNotFound):
		return statusError(codes.NotFound, reasonKeyNotFound, "key not found")
	default:
		if n.logger != nil {
			n.logger.Error("reachcache: rpc handler failed", "error", err)
		}
		return status.Error(codes.Internal, "internal error")
	}
}

// Get handles an owner-side Get RPC.
func (n *Node) Get(ctx context.Context, req *proto.GetRequest) (*proto.GetResponse, error) {
	g, err := n.lookupGroup(req.GetGroup())
	if err != nil {
		return nil, err
	}
	view, err := g.getOwn(ctx, req.GetKey())
	if err != nil {
		return nil, n.localErrorStatus(ctx, err)
	}
	return &proto.GetResponse{Value: view.internalBytes()}, nil
}

// Set handles an owner-side Set RPC.
func (n *Node) Set(ctx context.Context, req *proto.SetRequest) (*proto.SetResponse, error) {
	g, err := n.lookupGroup(req.GetGroup())
	if err != nil {
		return nil, err
	}
	ttlNs := req.GetTtlNs()
	if ttlNs < 0 {
		return nil, statusError(codes.InvalidArgument, reasonInvalidTTL, "ttl must not be negative")
	}
	if err := g.setOwn(ctx, req.GetKey(), req.GetValue(), time.Duration(ttlNs)); err != nil {
		return nil, n.localErrorStatus(ctx, err)
	}
	return &proto.SetResponse{}, nil
}

// Delete handles an owner-side Delete RPC.
func (n *Node) Delete(ctx context.Context, req *proto.DeleteRequest) (*proto.DeleteResponse, error) {
	g, err := n.lookupGroup(req.GetGroup())
	if err != nil {
		return nil, err
	}
	if err := g.deleteOwn(ctx, req.GetKey()); err != nil {
		return nil, n.localErrorStatus(ctx, err)
	}
	return &proto.DeleteResponse{}, nil
}

// Close gracefully shuts down the node: health NOT_SERVING, deregister, stop
// membership watch, graceful-stop gRPC (forced when ctx expires), close the
// client pool, close all groups and close the resolver. It is idempotent.
func (n *Node) Close(ctx context.Context) error {
	ctx = normalizeContext(ctx)

	n.closeMu.Lock()
	if n.closeStarted {
		done := n.closeDone
		n.closeMu.Unlock()
		if n.inAnyCallback() {
			return nil
		}
		select {
		case <-done:
			n.closeGroups()
			n.closeMu.Lock()
			err := n.closeErr
			n.closeMu.Unlock()
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	n.closeStarted = true
	n.closeMu.Unlock()

	var errs []error
	n.startMu.Lock()
	n.state = nodeClosed
	registered := n.registered
	n.registered = false
	n.startMu.Unlock()

	n.srv.SetServing(false)
	if registered {
		if reg, ok := n.cfg.Discovery.(Registrar); ok {
			dctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := reg.Deregister(dctx, n.cfg.ServiceName, n.cfg.AdvertiseAddr); err != nil {
				n.logWarn("reachcache: deregister failed", "error", err)
			}
			cancel()
		}
	}

	n.lifeCancel()

	n.startMu.Lock()
	watchDone := n.watchDone
	n.watchDone = nil
	n.startMu.Unlock()
	if watchDone != nil {
		<-watchDone
	}

	n.startMu.Lock()
	lis := n.listener
	n.listener = nil
	serveDone := n.serveDone
	n.serveDone = nil
	n.startMu.Unlock()
	if lis != nil {
		stopped := make(chan struct{})
		go func() {
			n.srv.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-ctx.Done():
			n.srv.Stop()
			<-stopped
			errs = append(errs, ctx.Err())
		}
		if serveDone != nil {
			<-serveDone
		}
	}

	if err := n.pool.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close client pool: %w", err))
	}
	n.closeGroups()
	if err := n.cfg.Discovery.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close resolver: %w", err))
	}

	err := errors.Join(errs...)
	n.closeMu.Lock()
	n.closeErr = err
	n.closeMu.Unlock()
	close(n.closeDone)
	return err
}

func (n *Node) closeGroups() {
	n.groupsMu.RLock()
	groups := make([]*Group, 0, len(n.groups))
	for _, g := range n.groups {
		groups = append(groups, g)
	}
	n.groupsMu.RUnlock()
	for _, g := range groups {
		g.Close()
	}
}

func (n *Node) inAnyCallback() bool {
	n.groupsMu.RLock()
	defer n.groupsMu.RUnlock()
	for _, g := range n.groups {
		if g.inCallback() {
			return true
		}
	}
	return false
}
