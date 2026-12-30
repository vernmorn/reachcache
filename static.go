package reachcache

import (
	"context"
	"errors"
	"sort"
	"sync"
)

type staticSub struct {
	ch   chan []string
	once sync.Once
}

func (s *staticSub) close() { s.once.Do(func() { close(s.ch) }) }

// StaticResolver is an in-memory Resolver for tests, single-process
// multi-node setups and fixed-topology deployments.
//
// Watch immediately delivers the current member snapshot; SetMembers then
// delivers new snapshots using a single-slot latest-wins buffer per watcher so
// a slow consumer never blocks updates and always converges to the latest
// membership.
type StaticResolver struct {
	mu       sync.Mutex
	members  []string
	subs     map[*staticSub]struct{}
	closed   bool
	closedCh chan struct{}
}

// NewStaticResolver creates a resolver initialized with members.
func NewStaticResolver(members ...string) *StaticResolver {
	s := &StaticResolver{
		subs:     make(map[*staticSub]struct{}),
		closedCh: make(chan struct{}),
	}
	s.SetMembers(members)
	return s
}

func normalizeMembers(members []string) []string {
	seen := make(map[string]struct{}, len(members))
	out := make([]string, 0, len(members))
	for _, m := range members {
		if m == "" {
			continue
		}
		if _, ok := seen[m]; ok {
			continue
		}
		seen[m] = struct{}{}
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// SetMembers replaces the member set and notifies all active watchers.
func (s *StaticResolver) SetMembers(members []string) {
	snap := normalizeMembers(members)
	s.mu.Lock()
	s.members = snap
	for sub := range s.subs {
		// Latest-wins: discard an unread older snapshot, then enqueue the new one.
		select {
		case <-sub.ch:
		default:
		}
		select {
		case sub.ch <- cloneStrings(snap):
		default:
		}
	}
	s.mu.Unlock()
}

// Watch implements Resolver.
func (s *StaticResolver) Watch(ctx context.Context, _ string) (<-chan []string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("reachcache: static resolver is closed")
	}
	ch := make(chan []string, 1)
	ch <- cloneStrings(s.members)
	sub := &staticSub{ch: ch}
	s.subs[sub] = struct{}{}
	s.mu.Unlock()

	go func() {
		select {
		case <-ctx.Done():
		case <-s.closedCh:
		}
		s.mu.Lock()
		if _, ok := s.subs[sub]; ok {
			delete(s.subs, sub)
			sub.close()
		}
		s.mu.Unlock()
	}()
	return ch, nil
}

// Close implements Resolver. It is idempotent and closes all watch channels.
func (s *StaticResolver) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	close(s.closedCh)
	for sub := range s.subs {
		delete(s.subs, sub)
		sub.close()
	}
	return nil
}
