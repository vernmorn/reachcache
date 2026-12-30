// Command single demonstrates a standalone single-node ReachCache Group.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/vernmorn/reachcache"
)

func main() {
	ctx := context.Background()

	group, err := reachcache.NewGroup(reachcache.GroupConfig{
		Name:     "users",
		MaxBytes: 64 << 20,
		TTL:      10 * time.Minute,
		Getter: reachcache.GetterFunc(func(_ context.Context, key string) ([]byte, error) {
			fmt.Printf("[source] loading %s\n", key)
			return []byte("profile:" + key), nil
		}),
	})
	if err != nil {
		log.Fatalf("create group: %v", err)
	}
	defer group.Close()

	// First Get loads from the source and fills the cache; the second is a hit.
	for i := 0; i < 2; i++ {
		v, err := group.Get(ctx, "user:42")
		if err != nil {
			log.Fatalf("get user:42: %v", err)
		}
		fmt.Printf("Get user:42 -> %s\n", v.String())
	}

	// Set writes directly to the local cache.
	if err := group.Set(ctx, "user:7", []byte("profile:user:7 (manual)")); err != nil {
		log.Fatalf("set user:7: %v", err)
	}
	v, err := group.Get(ctx, "user:7")
	if err != nil {
		log.Fatalf("get user:7: %v", err)
	}
	fmt.Printf("Get user:7 -> %s\n", v.String())

	st := group.Stats()
	fmt.Printf("stats: hits=%d misses=%d loads=%d entries=%d bytes=%d max_bytes=%d\n",
		st.Hits, st.Misses, st.Loads, st.Entries, st.Bytes, st.MaxBytes)
}
