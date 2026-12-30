package reachcache

import (
	"context"
	"testing"
)

func BenchmarkGroupLocalHit(b *testing.B) {
	g, err := NewGroup(GroupConfig{
		Name:     "bench",
		MaxBytes: 64 << 20,
		Getter: GetterFunc(func(context.Context, string) ([]byte, error) {
			return []byte("value"), nil
		}),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer g.Close()

	ctx := context.Background()
	if err := g.Set(ctx, "hot", []byte("value")); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := g.Get(ctx, "hot"); err != nil {
				b.Errorf("Get: %v", err)
				return
			}
		}
	})
}
