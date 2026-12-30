// Package ring implements the deterministic consistency-hash ring used to
// route cache keys to their owner node.
//
// The algorithm is fixed (v1) so that every node in a cluster computes the
// exact same key-to-owner mapping from the same member set:
//
//   - 100 virtual nodes per member
//   - virtual node hash: CRC32-IEEE("reachcache-v1#" + addr + "#" + itoa(i))
//   - virtual nodes sorted by (hash, addr) ascending
//   - key hash: CRC32-IEEE(key); first virtual node with hash >= keyHash,
//     wrapping to index 0 if past the end
//
// A Ring is an immutable snapshot: it is safe for concurrent reads without
// locking and must not be mutated after Build returns.
package ring

import (
	"hash/crc32"
	"sort"
	"strconv"
)

// replicas is the fixed number of virtual nodes per member (algorithm v1).
// It is intentionally unexported and must never be configurable: all nodes
// must agree on it.
const replicas = 100

// vnode is one virtual node on the ring.
type vnode struct {
	hash uint32
	addr string
}

// Ring is an immutable snapshot of the consistent-hash ring.
// The zero value (and nil) is an empty ring.
type Ring struct {
	nodes []vnode
}

// Build constructs an immutable ring snapshot from the member addresses.
// Empty strings and duplicate addresses are ignored, and the input order
// does not affect the result. Build(nil) or an empty member slice returns an
// empty ring safe to call Owner on.
func Build(members []string) *Ring {
	seen := make(map[string]struct{}, len(members))
	unique := make([]string, 0, len(members))
	for _, addr := range members {
		if addr == "" {
			continue
		}
		if _, ok := seen[addr]; ok {
			continue
		}
		seen[addr] = struct{}{}
		unique = append(unique, addr)
	}

	nodes := make([]vnode, 0, len(unique)*replicas)
	for _, addr := range unique {
		prefix := "reachcache-v1#" + addr + "#"
		for i := 0; i < replicas; i++ {
			nodes = append(nodes, vnode{
				hash: crc32.ChecksumIEEE([]byte(prefix + strconv.Itoa(i))),
				addr: addr,
			})
		}
	}

	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].hash != nodes[j].hash {
			return nodes[i].hash < nodes[j].hash
		}
		return nodes[i].addr < nodes[j].addr
	})

	return &Ring{nodes: nodes}
}

// Owner returns the member address that owns key. It returns "" when the
// ring is empty or the receiver is nil. The empty key is hashed like any
// other key; rejecting empty keys is the caller's responsibility.
func (r *Ring) Owner(key string) string {
	if r == nil || len(r.nodes) == 0 {
		return ""
	}

	keyHash := crc32.ChecksumIEEE([]byte(key))
	idx := sort.Search(len(r.nodes), func(i int) bool {
		return r.nodes[i].hash >= keyHash
	})
	if idx == len(r.nodes) {
		idx = 0
	}
	return r.nodes[idx].addr
}
