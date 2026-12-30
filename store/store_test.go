package store

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"
)

type testValue struct {
	data []byte
}

func (v *testValue) Len() int { return len(v.data) }

func newVal(n int) *testValue { return &testValue{data: make([]byte, n)} }

var testPolicies = []Policy{PolicyLRU, PolicyLRU2}

func mustStore(t *testing.T, opts Options) Store {
	t.Helper()
	if opts.CleanupInterval == 0 {
		opts.CleanupInterval = time.Hour
	}
	s, err := New(opts)
	if err != nil {
		t.Fatalf("New(%+v): %v", opts, err)
	}
	t.Cleanup(s.Close)
	return s
}

func waitKeys(t *testing.T, ch <-chan string, n int) []string {
	t.Helper()
	got := make([]string, 0, n)
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for len(got) < n {
		select {
		case k := <-ch:
			got = append(got, k)
		case <-timer.C:
			t.Fatalf("timed out waiting for %d events, got %v", n, got)
		}
	}
	return got
}

func TestNewConfigValidation(t *testing.T) {
	invalid := []Options{
		{MaxBytes: 0},
		{MaxBytes: -1},
		{MaxBytes: 10, Policy: Policy("lfu")},
		{MaxBytes: 10, Buckets: 3},
		{MaxBytes: 10, Buckets: -2},
		{MaxBytes: 10, Buckets: 2048},
		{MaxBytes: 10, ProtectedRatio: 1},
		{MaxBytes: 10, ProtectedRatio: -0.1},
		{MaxBytes: 10, CleanupInterval: -time.Second},
	}
	for _, o := range invalid {
		s, err := New(o)
		if err == nil || !errors.Is(err, ErrInvalidConfig) {
			if s != nil {
				s.Close()
			}
			t.Errorf("New(%+v) = (%v, %v), want ErrInvalidConfig", o, s, err)
		}
	}

	s := mustStore(t, Options{MaxBytes: 1024})
	e := s.(*engine)
	if e.policy != PolicyLRU2 {
		t.Fatalf("default policy = %q, want %q", e.policy, PolicyLRU2)
	}
	if len(e.buckets) != defaultBuckets {
		t.Fatalf("default buckets = %d, want %d", len(e.buckets), defaultBuckets)
	}
	// floor(1024 * 0.8 / 16) = 51
	if e.buckets[0].protectedTarget != 51 {
		t.Fatalf("default protected target = %d, want 51", e.buckets[0].protectedTarget)
	}

	s2 := mustStore(t, Options{MaxBytes: 100, Policy: PolicyLRU, Buckets: 1})
	e2 := s2.(*engine)
	if e2.policy != PolicyLRU || len(e2.buckets) != 1 || e2.buckets[0].lru2 {
		t.Fatalf("explicit options not applied: policy=%q buckets=%d lru2=%v",
			e2.policy, len(e2.buckets), e2.buckets[0].lru2)
	}
}

func TestSetGetDelete(t *testing.T) {
	for _, policy := range testPolicies {
		t.Run(string(policy), func(t *testing.T) {
			s := mustStore(t, Options{MaxBytes: 1024, Policy: policy})
			if v, ok := s.Get("missing"); ok || v != nil {
				t.Fatalf("Get(missing) = (%v, %v), want (nil, false)", v, ok)
			}

			v1 := newVal(10)
			if err := s.Set("k", v1, 0); err != nil {
				t.Fatalf("Set: %v", err)
			}
			got, ok := s.Get("k")
			if !ok || got != v1 {
				t.Fatalf("Get(k) = (%v, %v), want original value", got, ok)
			}
			if st := s.Stats(); st.Entries != 1 || st.Bytes != int64(len("k")+10) {
				t.Fatalf("Stats after first Set = %+v", st)
			}

			v2 := newVal(25)
			if err := s.Set("k", v2, 0); err != nil {
				t.Fatalf("update Set: %v", err)
			}
			got, ok = s.Get("k")
			if !ok || got != v2 {
				t.Fatalf("Get(k) after update = (%v, %v), want new value", got, ok)
			}
			if st := s.Stats(); st.Entries != 1 || st.Bytes != int64(len("k")+25) {
				t.Fatalf("Stats after update = %+v", st)
			}

			if !s.Delete("k") {
				t.Fatal("Delete(k) = false, want true")
			}
			if s.Delete("k") {
				t.Fatal("second Delete(k) = true, want false")
			}
			if v, ok := s.Get("k"); ok || v != nil {
				t.Fatalf("Get(k) after Delete = (%v, %v), want (nil, false)", v, ok)
			}
			if st := s.Stats(); st.Entries != 0 || st.Bytes != 0 {
				t.Fatalf("Stats after Delete = %+v", st)
			}

			// Empty key and empty value are valid at the store layer.
			if err := s.Set("", newVal(0), 0); err != nil {
				t.Fatalf("Set empty key/value: %v", err)
			}
			if v, ok := s.Get(""); !ok || v.Len() != 0 {
				t.Fatalf("Get empty key = (%v, %v), want empty value hit", v, ok)
			}
			if !s.Delete("") {
				t.Fatal("Delete empty key = false, want true")
			}
		})
	}
}

func TestSetValidation(t *testing.T) {
	s := mustStore(t, Options{MaxBytes: 64, Policy: PolicyLRU})
	if err := s.Set("nil", nil, 0); !errors.Is(err, ErrNilValue) {
		t.Fatalf("Set(nil) = %v, want ErrNilValue", err)
	}
	if err := s.Set("ttl", newVal(1), -time.Second); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("Set(negative ttl) = %v, want ErrInvalidTTL", err)
	}
	if err := s.Set("big", newVal(64), 0); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("Set(too large) = %v, want ErrValueTooLarge", err)
	}
	if st := s.Stats(); st.Entries != 0 || st.Bytes != 0 {
		t.Fatalf("rejected writes changed stats: %+v", st)
	}

	if err := s.Set("a", newVal(10), 0); err != nil {
		t.Fatalf("Set(a): %v", err)
	}
	if err := s.Set("a", newVal(100), 0); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("oversize update = %v, want ErrValueTooLarge", err)
	}
	v, ok := s.Get("a")
	if !ok || v.Len() != 10 {
		t.Fatalf("oversize update corrupted entry: got (%v, %v)", v, ok)
	}
	if st := s.Stats(); st.Bytes != int64(len("a")+10) {
		t.Fatalf("bytes after rejected update = %d, want %d", st.Bytes, len("a")+10)
	}

	s.Close()
	if err := s.Set("after-close", newVal(1), 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("Set after Close = %v, want ErrClosed", err)
	}
}

func TestTTLExpiry(t *testing.T) {
	for _, policy := range testPolicies {
		t.Run(string(policy), func(t *testing.T) {
			events := make(chan string, 8)
			s := mustStore(t, Options{
				MaxBytes: 1024,
				Policy:   policy,
				OnEvicted: func(key string, _ Value) {
					events <- key
				},
			})

			if err := s.Set("exp", newVal(4), 30*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			if err := s.Set("live", newVal(4), 0); err != nil {
				t.Fatal(err)
			}
			// Updating with TTL 0 clears any previous expiration.
			if err := s.Set("persist", newVal(4), 30*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			if err := s.Set("persist", newVal(4), 0); err != nil {
				t.Fatal(err)
			}
			<-time.After(80 * time.Millisecond)

			// Len excludes expired entries even before any removal happens.
			if n := s.Len(); n != 2 {
				t.Fatalf("Len with one expired entry = %d, want 2", n)
			}
			if v, ok := s.Get("exp"); ok || v != nil {
				t.Fatalf("Get(expired) = (%v, %v), want (nil, false)", v, ok)
			}
			if got := s.Stats().Expirations; got != 1 {
				t.Fatalf("Expirations after lazy Get = %d, want 1", got)
			}

			if err := s.Set("exp2", newVal(4), 20*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			<-time.After(60 * time.Millisecond)
			if s.Delete("exp2") {
				t.Fatal("Delete(expired) = true, want false")
			}
			if got := s.Stats().Expirations; got != 2 {
				t.Fatalf("Expirations after Delete(expired) = %d, want 2", got)
			}
			got := waitKeys(t, events, 2)
			sort.Strings(got)
			if got[0] != "exp" || got[1] != "exp2" {
				t.Fatalf("expiration events = %v, want [exp exp2]", got)
			}
			for _, key := range []string{"live", "persist"} {
				if _, ok := s.Get(key); !ok {
					t.Fatalf("%s disappeared", key)
				}
			}
		})
	}
}

func TestTTLBackgroundSweep(t *testing.T) {
	for _, policy := range testPolicies {
		t.Run(string(policy), func(t *testing.T) {
			events := make(chan string, 4)
			s := mustStore(t, Options{
				MaxBytes:        1024,
				Policy:          policy,
				CleanupInterval: 5 * time.Millisecond,
				OnEvicted: func(key string, _ Value) {
					events <- key
				},
			})
			if err := s.Set("short", newVal(8), 20*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			<-time.After(80 * time.Millisecond)
			keys := waitKeys(t, events, 1)
			if keys[0] != "short" {
				t.Fatalf("swept key = %q, want short", keys[0])
			}
			st := s.Stats()
			if st.Entries != 0 || st.Bytes != 0 || st.Expirations != 1 {
				t.Fatalf("Stats after sweep = %+v", st)
			}
			if n := s.Len(); n != 0 {
				t.Fatalf("Len after sweep = %d, want 0", n)
			}
		})
	}
}

func TestBudgetEnforcement(t *testing.T) {
	for _, policy := range testPolicies {
		t.Run(string(policy), func(t *testing.T) {
			s := mustStore(t, Options{MaxBytes: 100, Policy: policy, Buckets: 1})
			for i := 1; i <= 5; i++ {
				key := fmt.Sprintf("k%d", i)
				if err := s.Set(key, newVal(20), 0); err != nil {
					t.Fatalf("Set(%s): %v", key, err)
				}
			}
			st := s.Stats()
			if st.Entries != 4 || st.Bytes != 88 || st.Evictions != 1 {
				t.Fatalf("Stats after 5x22-byte inserts into 100-byte budget = %+v", st)
			}
			if _, ok := s.Get("k1"); ok {
				t.Fatal("oldest entry k1 should have been evicted")
			}
			for _, key := range []string{"k2", "k3", "k4", "k5"} {
				if _, ok := s.Get(key); !ok {
					t.Fatalf("%s missing after eviction", key)
				}
			}

			// Growing an existing entry triggers eviction in the same call.
			s2 := mustStore(t, Options{MaxBytes: 60, Policy: policy, Buckets: 1})
			for _, key := range []string{"a", "b", "c"} {
				if err := s2.Set(key, newVal(15), 0); err != nil {
					t.Fatalf("Set(%s): %v", key, err)
				}
			}
			if err := s2.Set("a", newVal(30), 0); err != nil {
				t.Fatalf("grow a: %v", err)
			}
			st = s2.Stats()
			if st.Bytes != 47 || st.Entries != 2 || st.Evictions != 1 {
				t.Fatalf("Stats after growing update = %+v", st)
			}
			if _, ok := s2.Get("b"); ok {
				t.Fatal("b should have been evicted after growing a")
			}
			got, ok := s2.Get("a")
			if !ok || got.Len() != 30 {
				t.Fatalf("Get(a) = (%v, %v), want 30-byte value", got, ok)
			}
		})
	}
}

func TestClearAndCumulativeStats(t *testing.T) {
	for _, policy := range testPolicies {
		t.Run(string(policy), func(t *testing.T) {
			events := make(chan string, 8)
			s := mustStore(t, Options{
				MaxBytes: 100,
				Policy:   policy,
				Buckets:  1,
				OnEvicted: func(key string, _ Value) {
					events <- key
				},
			})
			// One capacity eviction first, so we can verify Clear preserves counters.
			for i := 1; i <= 5; i++ {
				if err := s.Set(fmt.Sprintf("k%d", i), newVal(20), 0); err != nil {
					t.Fatal(err)
				}
			}
			waitKeys(t, events, 1) // eviction of k1
			before := s.Stats()

			s.Clear()
			cleared := waitKeys(t, events, 4)
			sort.Strings(cleared)
			want := []string{"k2", "k3", "k4", "k5"}
			for i := range want {
				if cleared[i] != want[i] {
					t.Fatalf("Clear events = %v, want %v", cleared, want)
				}
			}
			after := s.Stats()
			if after.Entries != 0 || after.Bytes != 0 {
				t.Fatalf("Stats after Clear = %+v", after)
			}
			if after.Evictions != before.Evictions || after.Expirations != before.Expirations {
				t.Fatalf("Clear reset cumulative counters: before=%+v after=%+v", before, after)
			}
			if n := s.Len(); n != 0 {
				t.Fatalf("Len after Clear = %d, want 0", n)
			}
			// Store remains usable.
			if err := s.Set("new", newVal(5), 0); err != nil {
				t.Fatalf("Set after Clear: %v", err)
			}
			if v, ok := s.Get("new"); !ok || v.Len() != 5 {
				t.Fatalf("Get after Clear = (%v, %v)", v, ok)
			}
		})
	}
}

func TestCloseSemantics(t *testing.T) {
	s, err := New(Options{MaxBytes: 256, Policy: PolicyLRU2, CleanupInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Set("a", newVal(10), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("b", newVal(20), 0); err != nil {
		t.Fatal(err)
	}
	before := s.Stats()

	// Concurrent Close calls must all return and be idempotent.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Close()
		}()
	}
	closed := make(chan struct{})
	go func() { wg.Wait(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent Close deadlocked")
	}

	s.Close()
	if v, ok := s.Get("a"); ok || v != nil {
		t.Fatalf("Get after Close = (%v, %v), want (nil, false)", v, ok)
	}
	if err := s.Set("c", newVal(1), 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("Set after Close = %v, want ErrClosed", err)
	}
	if s.Delete("a") {
		t.Fatal("Delete after Close = true, want false")
	}
	s.Clear()
	if n := s.Len(); n != 0 {
		t.Fatalf("Len after Close = %d, want 0", n)
	}
	after := s.Stats()
	if after.Entries != before.Entries || after.Bytes != before.Bytes || after.MaxBytes != before.MaxBytes {
		t.Fatalf("post-Close Stats = %+v, want last values from %+v", after, before)
	}
}

func TestConcurrentAccessAccounting(t *testing.T) {
	for _, policy := range testPolicies {
		t.Run(string(policy), func(t *testing.T) {
			const maxBytes = 1024
			s := mustStore(t, Options{MaxBytes: maxBytes, Policy: policy, Buckets: 4})
			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; i < 300; i++ {
						key := fmt.Sprintf("k%d", (g*7+i)%64)
						switch i % 4 {
						case 0:
							_ = s.Set(key, newVal(16+(i%32)), 0)
						case 1:
							_, _ = s.Get(key)
						case 2:
							_ = s.Set(key, newVal(8), time.Minute)
						case 3:
							s.Delete(key)
						}
					}
				}(g)
			}
			wg.Wait()

			e := s.(*engine)
			total := e.usedBytes.Load()
			if total > maxBytes {
				t.Fatalf("usedBytes = %d, exceeds MaxBytes %d", total, maxBytes)
			}
			var sum int64
			for _, b := range e.buckets {
				b.mu.Lock()
				sum += b.usedBytes
				b.mu.Unlock()
			}
			if sum != total {
				t.Fatalf("bucket byte sum = %d, global usedBytes = %d", sum, total)
			}
			st := s.Stats()
			if st.Bytes != total {
				t.Fatalf("Stats.Bytes = %d, usedBytes = %d", st.Bytes, total)
			}
			if st.Bytes > st.MaxBytes {
				t.Fatalf("Stats bytes %d > max %d", st.Bytes, st.MaxBytes)
			}
		})
	}
}
