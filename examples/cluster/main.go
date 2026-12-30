// Command cluster starts two in-process ReachCache nodes with static service
// discovery and demonstrates owner-only routing, one-hop forwarding and stats.
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/vernmorn/reachcache"
)

func freeAddr() string {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("reserve port: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func main() {
	ctx := context.Background()
	addrs := []string{freeAddr(), freeAddr()}

	nodes := make([]*reachcache.Node, len(addrs))
	groups := make([]*reachcache.Group, len(addrs))
	for i, addr := range addrs {
		idx := i
		node, err := reachcache.NewNode(reachcache.NodeConfig{
			ServiceName:   "demo-cache",
			ListenAddr:    addr,
			AdvertiseAddr: addr,
			Discovery:     reachcache.NewStaticResolver(addrs...),
			// Development only: production requires TLS and AuthToken.
			AllowInsecure: true,
			RPCTimeout:    2 * time.Second,
		})
		if err != nil {
			log.Fatalf("create node-%d: %v", idx, err)
		}
		group, err := node.NewGroup(reachcache.GroupConfig{
			Name:     "items",
			MaxBytes: 8 << 20,
			TTL:      5 * time.Minute,
			Getter: reachcache.GetterFunc(func(_ context.Context, key string) ([]byte, error) {
				fmt.Printf("[node-%d source] loading %s\n", idx, key)
				return []byte(fmt.Sprintf("from node-%d for %s", idx, key)), nil
			}),
		})
		if err != nil {
			log.Fatalf("create group on node-%d: %v", idx, err)
		}
		nodes[idx] = node
		groups[idx] = group
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, node := range nodes {
			_ = node.Close(shutdown)
		}
	}()

	for i, node := range nodes {
		startCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := node.Start(startCtx)
		cancel()
		if err != nil {
			log.Fatalf("start node-%d: %v", i, err)
		}
	}

	// Reads are sent to both nodes; non-owners forward one hop to the owner,
	// which is the only node that loads from the source and caches the value.
	for i := 0; i < 12; i++ {
		key := fmt.Sprintf("item-%02d", i)
		v, err := groups[i%len(groups)].Get(ctx, key)
		if err != nil {
			log.Fatalf("get %s: %v", key, err)
		}
		fmt.Printf("via node-%d: %s -> %s\n", i%len(groups), key, v.String())
	}

	// Writes and deletes are forwarded to the owner too.
	key := "item-00"
	if err := groups[0].Set(ctx, key, []byte("updated via node-0")); err != nil {
		log.Fatalf("set %s: %v", key, err)
	}
	v, err := groups[0].Get(ctx, key)
	if err != nil {
		log.Fatalf("get %s after set: %v", key, err)
	}
	fmt.Printf("after Set via node-0: %s -> %s\n", key, v.String())
	if err := groups[0].Delete(ctx, key); err != nil {
		log.Fatalf("delete %s: %v", key, err)
	}

	for i, group := range groups {
		st := group.Stats()
		fmt.Printf("node-%d stats: hits=%d misses=%d loads=%d entries=%d forwards=%d\n",
			i, st.Hits, st.Misses, st.Loads, st.Entries, st.Forwards)
	}
}
