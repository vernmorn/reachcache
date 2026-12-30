package store

import (
	"testing"
	"time"
)

func BenchmarkStoreParallel(b *testing.B) {
	const entries = 4096
	keys := make([]string, entries)
	vals := make([]*testValue, entries)
	for i := range keys {
		keys[i] = "bench-key-" + string(rune('a'+i%26)) + "-" + itoa(i)
		vals[i] = newVal(128)
	}

	for _, policy := range []Policy{PolicyLRU, PolicyLRU2} {
		b.Run(string(policy)+"/Get", func(b *testing.B) {
			s, err := New(Options{MaxBytes: 64 << 20, Policy: policy, CleanupInterval: time.Hour})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			for i := range keys {
				if err := s.Set(keys[i], vals[i], 0); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					s.Get(keys[i&(entries-1)])
					i++
				}
			})
		})

		b.Run(string(policy)+"/Set", func(b *testing.B) {
			s, err := New(Options{MaxBytes: 64 << 20, Policy: policy, CleanupInterval: time.Hour})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			for i := range keys {
				if err := s.Set(keys[i], vals[i], 0); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					_ = s.Set(keys[i&(entries-1)], vals[i&(entries-1)], 0)
					i++
				}
			})
		})
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func BenchmarkStoreReadHeavy(b *testing.B) {
	const entries = 4096
	keys := make([]string, entries)
	vals := make([]*testValue, entries)
	for i := range keys {
		keys[i] = "mix-key-" + itoa(i)
		vals[i] = newVal(128)
	}
	for _, policy := range []Policy{PolicyLRU, PolicyLRU2} {
		b.Run(string(policy), func(b *testing.B) {
			s, err := New(Options{MaxBytes: 64 << 20, Policy: policy, CleanupInterval: time.Hour})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			for i := range keys {
				if err := s.Set(keys[i], vals[i], 0); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					idx := i & (entries - 1)
					if i%10 == 0 {
						_ = s.Set(keys[idx], vals[idx], 0)
					} else {
						s.Get(keys[idx])
					}
					i++
				}
			})
		})
	}
}
