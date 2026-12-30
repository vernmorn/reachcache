package store

import "testing"

func TestLRUEvictionOrder(t *testing.T) {
	s := mustStore(t, Options{MaxBytes: 60, Policy: PolicyLRU, Buckets: 1})
	// Each entry: 1-byte key + 19-byte value = 20 bytes; three fit exactly.
	for _, k := range []string{"a", "b", "c"} {
		if err := s.Set(k, newVal(19), 0); err != nil {
			t.Fatal(err)
		}
	}
	// Refresh a: order becomes a, c, b (b is now least recently used).
	if _, ok := s.Get("a"); !ok {
		t.Fatal("Get(a) miss")
	}
	if err := s.Set("d", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Get("b"); ok {
		t.Fatal("b should be evicted as least recently used")
	}
	for _, k := range []string{"a", "c", "d"} {
		if _, ok := s.Get(k); !ok {
			t.Fatalf("%s missing after eviction of b", k)
		}
	}
	if st := s.Stats(); st.Entries != 3 || st.Bytes != 60 || st.Evictions != 1 {
		t.Fatalf("Stats = %+v", st)
	}

	// Updating c moves it to the front; inserting e must then evict a.
	// Current recency after the Gets above: d, c, a -> after Set(c): c, d, a.
	if err := s.Set("c", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("e", newVal(19), 0); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Get("a"); ok {
		t.Fatal("a should be evicted after c was refreshed")
	}
	for _, k := range []string{"c", "d", "e"} {
		if _, ok := s.Get(k); !ok {
			t.Fatalf("%s missing after eviction of a", k)
		}
	}
	if st := s.Stats(); st.Bytes != 60 || st.Evictions != 2 {
		t.Fatalf("Stats = %+v", st)
	}
}
