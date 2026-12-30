package ring

import (
	"fmt"
	"hash/crc32"
	"strconv"
	"sync"
	"testing"
)

// referenceOwner is an independent hand-written implementation of the v1
// ring algorithm. It builds every virtual node and scans them linearly to
// pick the smallest (hash, addr) >= keyHash, wrapping to the global minimum.
// It deliberately shares no code or internal state with Ring.
func referenceOwner(members []string, key string) string {
	type entry struct {
		hash uint32
		addr string
	}
	seen := make(map[string]bool, len(members))
	var entries []entry
	for _, addr := range members {
		if addr == "" || seen[addr] {
			continue
		}
		seen[addr] = true
		for i := 0; i < 100; i++ {
			entries = append(entries, entry{
				hash: crc32.ChecksumIEEE([]byte("reachcache-v1#" + addr + "#" + strconv.Itoa(i))),
				addr: addr,
			})
		}
	}
	if len(entries) == 0 {
		return ""
	}

	keyHash := crc32.ChecksumIEEE([]byte(key))
	better := func(a, b entry) bool {
		if a.hash != b.hash {
			return a.hash < b.hash
		}
		return a.addr < b.addr
	}

	var bestGE entry
	foundGE := false
	bestAll := entries[0]
	for _, e := range entries {
		if e.hash >= keyHash && (!foundGE || better(e, bestGE)) {
			bestGE = e
			foundGE = true
		}
		if better(e, bestAll) {
			bestAll = e
		}
	}
	if foundGE {
		return bestGE.addr
	}
	return bestAll.addr
}

func TestBuildOrderDuplicatesAndEmptiesIgnored(t *testing.T) {
	base := []string{"10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.3:9000"}
	variants := [][]string{
		base,
		{"10.0.0.3:9000", "10.0.0.1:9000", "10.0.0.2:9000"},
		{"10.0.0.2:9000", "10.0.0.2:9000", "", "10.0.0.1:9000", "10.0.0.3:9000", "10.0.0.1:9000"},
		{"", "10.0.0.3:9000", "10.0.0.2:9000", "", "10.0.0.1:9000", "10.0.0.3:9000"},
	}

	ref := Build(base)
	if got := len(ref.nodes); got != 300 {
		t.Fatalf("Build(%v) produced %d virtual nodes, want 300", base, got)
	}
	for _, members := range variants {
		r := Build(members)
		if len(r.nodes) != len(ref.nodes) {
			t.Fatalf("Build(%v) produced %d virtual nodes, want %d", members, len(r.nodes), len(ref.nodes))
		}
		for i := 0; i < 500; i++ {
			key := fmt.Sprintf("key-%04d", i)
			if got, want := r.Owner(key), ref.Owner(key); got != want {
				t.Fatalf("members %v key %q: Owner=%q, want %q", members, key, got, want)
			}
		}
		for i := range ref.nodes {
			if r.nodes[i] != ref.nodes[i] {
				t.Fatalf("members %v: virtual node %d = %+v, want %+v", members, i, r.nodes[i], ref.nodes[i])
			}
		}
	}
}

func TestOwnerSingleMemberAndEmptyRing(t *testing.T) {
	const addr = "10.0.0.1:9000"
	single := Build([]string{addr})
	if single == nil {
		t.Fatal("Build returned nil ring")
	}
	keys := []string{"", "a", "alpha", "user:1001", "key-9999"}
	for _, key := range keys {
		if got := single.Owner(key); got != addr {
			t.Errorf("single member Owner(%q) = %q, want %q", key, got, addr)
		}
	}

	empties := map[string]*Ring{
		"nil receiver":  nil,
		"nil members":   Build(nil),
		"empty slice":   Build([]string{}),
		"empty strings": Build([]string{"", "", ""}),
	}
	empties["zero value"] = &Ring{}
	for name, r := range empties {
		for _, key := range keys {
			if got := r.Owner(key); got != "" {
				t.Errorf("%s Owner(%q) = %q, want empty", name, key, got)
			}
		}
	}
}

func TestOwnerMatchesReferenceImplementation(t *testing.T) {
	memberSets := [][]string{
		{"a"},
		{"node-1:8080", "node-2:8080"},
		{"10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.3:9000"},
		{"", "cache-a", "cache-b", "cache-a", "cache-c", "cache-d"},
		{"192.168.1.10:7000", "192.168.1.11:7000", "192.168.1.12:7000", "192.168.1.13:7000", "192.168.1.14:7000"},
	}
	keys := []string{""}
	for i := 0; i < 200; i++ {
		keys = append(keys, fmt.Sprintf("user:%d", i), fmt.Sprintf("group/cache/key-%d", i))
	}
	keys = append(keys, "alpha", "beta", "gamma", "reachcache", "\x00", "中文键")

	for _, members := range memberSets {
		r := Build(members)
		for _, key := range keys {
			got := r.Owner(key)
			want := referenceOwner(members, key)
			if got != want {
				t.Fatalf("members %v key %q: Owner=%q, reference=%q", members, key, got, want)
			}
		}
	}
}

func TestOwnerKnownVectors(t *testing.T) {
	const (
		a = "10.0.0.1:9000"
		b = "10.0.0.2:9000"
		c = "10.0.0.3:9000"
	)
	members := []string{a, b, c}
	r := Build(members)

	vectors := []struct {
		key  string
		want string
	}{
		{"", c},
		{"alpha", a},
		{"beta", a},
		{"gamma", b},
		{"user:1001", b},
		{"cache:key:42", a},
		{"reachcache", c},
		{"zzzz-top", b},
	}
	for _, v := range vectors {
		if got := r.Owner(v.key); got != v.want {
			t.Errorf("Owner(%q) = %q, want %q", v.key, got, v.want)
		}
	}

	// Pin virtual-node naming and hashing so the algorithm cannot drift.
	vnodeVectors := []struct {
		addr string
		i    int
		hash uint32
	}{
		{a, 0, 3562794147},
		{a, 1, 2740771893},
		{a, 99, 332297586},
		{b, 0, 1523903296},
		{b, 1, 768859094},
		{b, 99, 709052855},
		{c, 0, 2524900318},
		{c, 1, 3782859592},
		{c, 99, 1027104244},
	}
	for _, v := range vnodeVectors {
		name := "reachcache-v1#" + v.addr + "#" + strconv.Itoa(v.i)
		if got := crc32.ChecksumIEEE([]byte(name)); got != v.hash {
			t.Errorf("hash(%q) = %d, want %d", name, got, v.hash)
		}
	}
}

func TestDistributionAcrossThreeMembers(t *testing.T) {
	members := []string{"10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.3:9000"}
	r := Build(members)
	counts := make(map[string]int, len(members))
	const numKeys = 3000
	for i := 0; i < numKeys; i++ {
		owner := r.Owner(fmt.Sprintf("key-%05d", i))
		counts[owner]++
	}
	for _, m := range members {
		if counts[m] == 0 {
			t.Errorf("member %q owns no keys: %v", m, counts)
		}
	}
	if len(counts) != len(members) {
		t.Errorf("owners = %v, want only members %v", counts, members)
	}
}

func TestInternalVnodeLayout(t *testing.T) {
	members := []string{"10.0.0.2:9000", "", "10.0.0.1:9000", "10.0.0.2:9000"}
	r := Build(members)
	if got, want := len(r.nodes), 2*100; got != want {
		t.Fatalf("len(nodes) = %d, want %d", got, want)
	}

	// Nodes must be sorted ascending by (hash, addr).
	for i := 1; i < len(r.nodes); i++ {
		prev, cur := r.nodes[i-1], r.nodes[i]
		if prev.hash > cur.hash || (prev.hash == cur.hash && prev.addr > cur.addr) {
			t.Fatalf("nodes not sorted at %d: %+v > %+v", i, prev, cur)
		}
	}

	// Every expected member vnode must exist with the exact v1 hash.
	got := make(map[vnode]bool, len(r.nodes))
	for _, n := range r.nodes {
		got[n] = true
	}
	for i := 0; i < 100; i++ {
		for _, addr := range []string{"10.0.0.1:9000", "10.0.0.2:9000"} {
			n := vnode{
				hash: crc32.ChecksumIEEE([]byte("reachcache-v1#" + addr + "#" + strconv.Itoa(i))),
				addr: addr,
			}
			if !got[n] {
				t.Errorf("missing virtual node %+v", n)
			}
		}
	}
}

func TestConcurrentOwnerReads(t *testing.T) {
	members := []string{"10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.3:9000"}
	r := Build(members)
	const workers = 8
	const perWorker = 500

	want := make([]string, perWorker)
	for i := range want {
		want[i] = r.Owner(fmt.Sprintf("key-%04d", i))
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if got := r.Owner(fmt.Sprintf("key-%04d", i)); got != want[i] {
					t.Errorf("concurrent Owner(key-%04d) = %q, want %q", i, got, want[i])
					return
				}
			}
		}()
	}
	wg.Wait()
}
