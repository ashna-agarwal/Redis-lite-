package bench_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ashna/redis-lite/internal/store"
)

// These benchmarks exercise the store directly (no TCP overhead) to isolate
// pure in-memory performance. Run with:
//
//	go test -bench=. -benchmem -count=3 ./bench/
//	go test -race -bench=. ./bench/

func BenchmarkSetSerial(b *testing.B) {
	s := store.New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Set("key", "value", 0)
	}
}

func BenchmarkGetSerial(b *testing.B) {
	s := store.New()
	s.Set("key", "value", 0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Get("key")
	}
}

func BenchmarkIncrSerial(b *testing.B) {
	s := store.New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Incr("counter")
	}
}

func BenchmarkSetParallel(b *testing.B) {
	s := store.New()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Set(fmt.Sprintf("key-%d", i%10000), "value", 0)
			i++
		}
	})
}

func BenchmarkGetParallel(b *testing.B) {
	s := store.New()
	for i := 0; i < 10000; i++ {
		s.Set(fmt.Sprintf("key-%d", i), "value", 0)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Get(fmt.Sprintf("key-%d", i%10000))
			i++
		}
	})
}

func BenchmarkMixedReadWrite(b *testing.B) {
	// 80% reads, 20% writes — simulates a typical cache workload.
	s := store.New()
	for i := 0; i < 10000; i++ {
		s.Set(fmt.Sprintf("key-%d", i), "value", 0)
	}
	var mu sync.Mutex
	_ = mu
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("key-%d", i%10000)
			if i%5 == 0 {
				s.Set(key, "new-value", 0)
			} else {
				s.Get(key)
			}
			i++
		}
	})
}

func BenchmarkTTLSet(b *testing.B) {
	s := store.New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Set("k", "v", time.Hour)
	}
}

func BenchmarkSweep(b *testing.B) {
	s := store.New()
	// Populate with half-expired keys.
	for i := 0; i < 1000; i++ {
		s.Set(fmt.Sprintf("live-%d", i), "v", 0)
		s.Set(fmt.Sprintf("dead-%d", i), "v", time.Nanosecond)
	}
	time.Sleep(time.Millisecond)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Sweep()
	}
}
