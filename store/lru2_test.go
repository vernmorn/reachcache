package store

import "testing"

// newLRU2Fixture uses one bucket, 60-byte budget, ratio 0.5 -> protected
// target is 30 bytes. Each 1-byte key with a 19-byte value costs 20 bytes.
func newLRU2Fixture(t *testing.T) Store {
	t.Helper()
	return mustStore(t, Options{
		MaxBytes:       60,
		Policy:         PolicyLRU2,
		Buckets:        1,
		ProtectedRatio: 0.5,
	})
}

func TestLRU2PromotionProtectsHotEntry(t *testing.T) {
	s := newLRU2Fixture(t)
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(k, newVal(19), 0); err != nil {
			t.Fatal(err)
		}
	}
	// Second access promotes a from probation to protected.
	if _, ok := s.Get("a"); !ok {
		t.Fatal("Get(a) miss")
	}
	if err := s.Set("d", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	// Victim is the probation tail: b (oldest untouched new entry), not hot a.
	if _, ok := s.Get("b"); ok {
		t.Fatal("b should be evicted from probation")
	}
	for _, k := range []string{"a", "c", "d"} {
		if _, ok := s.Get(k); !ok {
			t.Fatalf("%s missing after eviction of b", k)
		}
	}
	if st := s.Stats(); st.Entries != 3 || st.Bytes != 60 || st.Evictions != 1 {
		t.Fatalf("Stats = %+v", st)
	}
}

func TestLRU2DemotesProtectedWhenOverTarget(t *testing.T) {
	s := newLRU2Fixture(t)
	if err := s.Set("a", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("b", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	// Promote a (protected = 20 bytes <= target 30).
	if _, ok := s.Get("a"); !ok {
		t.Fatal("Get(a) miss")
	}
	// Promote b: protected would be 40 > 30, so oldest protected (a) is demoted
	// back to the probation head.
	if _, ok := s.Get("b"); !ok {
		t.Fatal("Get(b) miss")
	}
	if err := s.Set("c", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("d", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	// Victim is probation tail: a.
	if _, ok := s.Get("a"); ok {
		t.Fatal("demoted a should be evicted from probation")
	}
	for _, k := range []string{"b", "c", "d"} {
		if _, ok := s.Get(k); !ok {
			t.Fatalf("%s missing after eviction of a", k)
		}
	}
	if st := s.Stats(); st.Entries != 3 || st.Bytes != 60 || st.Evictions != 1 {
		t.Fatalf("Stats = %+v", st)
	}
}

func TestLRU2UpdateKeepsSingleLatestEntry(t *testing.T) {
	s := mustStore(t, Options{MaxBytes: 1024, Policy: PolicyLRU2, Buckets: 4})

	if err := s.Set("a", newVal(30), 0); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Get("a"); !ok { // promote to protected
		t.Fatal("Get(a) miss")
	}
	if err := s.Set("a", newVal(10), 0); err != nil {
		t.Fatal(err)
	}
	got, ok := s.Get("a")
	if !ok || got.Len() != 10 {
		t.Fatalf("Get(a) after shrink update = (%v, %v), want 10 bytes", got, ok)
	}
	if st := s.Stats(); st.Entries != 1 || st.Bytes != int64(len("a")+10) {
		t.Fatalf("Stats after shrink update = %+v", st)
	}

	if err := s.Set("a", newVal(100), 0); err != nil {
		t.Fatal(err)
	}
	got, ok = s.Get("a")
	if !ok || got.Len() != 100 {
		t.Fatalf("Get(a) after grow update = (%v, %v), want 100 bytes", got, ok)
	}
	if st := s.Stats(); st.Entries != 1 || st.Bytes != int64(len("a")+100) {
		t.Fatalf("Stats after grow update = %+v", st)
	}

	if !s.Delete("a") {
		t.Fatal("Delete(a) = false, want true")
	}
	if st := s.Stats(); st.Entries != 0 || st.Bytes != 0 {
		t.Fatalf("Stats after Delete = %+v", st)
	}
}
