package tests_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/ashna/redis-lite/internal/store"
)

func newStore() *store.Store { return store.New() }

// ─── Basic String Operations ──────────────────────────────────────────────────

func TestSetGet(t *testing.T) {
	s := newStore()
	s.Set("k", "v", 0)
	val, ok := s.Get("k")
	if !ok || val != "v" {
		t.Fatalf("expected v/true, got %q/%v", val, ok)
	}
}

func TestGetMiss(t *testing.T) {
	s := newStore()
	_, ok := s.Get("missing")
	if ok {
		t.Fatal("expected false for missing key")
	}
}

func TestDel(t *testing.T) {
	s := newStore()
	s.Set("k", "v", 0)
	if !s.Del("k") {
		t.Fatal("Del should return true for existing key")
	}
	if s.Del("k") {
		t.Fatal("Del should return false for missing key")
	}
}

func TestExists(t *testing.T) {
	s := newStore()
	s.Set("k", "v", 0)
	if !s.Exists("k") {
		t.Fatal("Exists should return true")
	}
	s.Del("k")
	if s.Exists("k") {
		t.Fatal("Exists should return false after Del")
	}
}

func TestOverwrite(t *testing.T) {
	s := newStore()
	s.Set("k", "v1", 0)
	s.Set("k", "v2", 0)
	val, _ := s.Get("k")
	if val != "v2" {
		t.Fatalf("expected v2, got %q", val)
	}
	// KeyCount should not double-count overwrites.
	if s.KeyCount() != 1 {
		t.Fatalf("expected keycount 1, got %d", s.KeyCount())
	}
}

// ─── TTL ─────────────────────────────────────────────────────────────────────

func TestTTLExpiry(t *testing.T) {
	s := newStore()
	s.Set("k", "v", 50*time.Millisecond)
	if _, ok := s.Get("k"); !ok {
		t.Fatal("key should exist immediately after Set")
	}
	time.Sleep(80 * time.Millisecond)
	if _, ok := s.Get("k"); ok {
		t.Fatal("key should have expired")
	}
}

func TestTTLNoPersist(t *testing.T) {
	s := newStore()
	s.Set("k", "v", 0)
	if ttl := s.TTL("k"); ttl != -1 {
		t.Fatalf("expected -1 TTL, got %d", ttl)
	}
}

func TestTTLMissing(t *testing.T) {
	s := newStore()
	if ttl := s.TTL("missing"); ttl != -2 {
		t.Fatalf("expected -2, got %d", ttl)
	}
}

func TestExpireCommand(t *testing.T) {
	s := newStore()
	s.Set("k", "v", 0)
	if !s.Expire("k", 50*time.Millisecond) {
		t.Fatal("Expire should return true for existing key")
	}
	time.Sleep(80 * time.Millisecond)
	if _, ok := s.Get("k"); ok {
		t.Fatal("key should have expired after Expire")
	}
}

func TestExpireMissingKey(t *testing.T) {
	s := newStore()
	if s.Expire("no-such-key", time.Second) {
		t.Fatal("Expire on missing key should return false")
	}
}

// ─── Atomic INCR ─────────────────────────────────────────────────────────────

func TestIncrFromZero(t *testing.T) {
	s := newStore()
	n, err := s.Incr("counter")
	if err != nil || n != 1 {
		t.Fatalf("expected 1/nil, got %d/%v", n, err)
	}
}

func TestIncrExisting(t *testing.T) {
	s := newStore()
	s.Set("counter", "10", 0)
	n, _ := s.Incr("counter")
	if n != 11 {
		t.Fatalf("expected 11, got %d", n)
	}
}

func TestIncrWrongType(t *testing.T) {
	s := newStore()
	s.Set("k", "not-an-int", 0)
	_, err := s.Incr("k")
	if err == nil {
		t.Fatal("expected error for non-integer value")
	}
}

// ─── List Operations ──────────────────────────────────────────────────────────

func TestLPushLRange(t *testing.T) {
	s := newStore()
	s.LPush("list", "a", "b", "c")
	vals, err := s.LRange("list", 0, -1)
	if err != nil || len(vals) != 3 {
		t.Fatalf("expected 3 elements, got %v / %v", vals, err)
	}
	// LPUSH list a b c: each element prepended left-to-right
	// final list head = c (last arg), then b, then a
	if vals[0] != "c" || vals[1] != "b" || vals[2] != "a" {
		t.Fatalf("unexpected order: %v", vals)
	}
}

func TestLRangeEmpty(t *testing.T) {
	s := newStore()
	vals, _ := s.LRange("missing", 0, -1)
	if len(vals) != 0 {
		t.Fatal("expected empty slice for missing list")
	}
}

func TestLPushWrongType(t *testing.T) {
	s := newStore()
	s.Set("k", "string", 0)
	_, err := s.LPush("k", "val")
	if err == nil {
		t.Fatal("expected WRONGTYPE error")
	}
}

// ─── Sweep ────────────────────────────────────────────────────────────────────

func TestSweep(t *testing.T) {
	s := newStore()
	s.Set("a", "1", 20*time.Millisecond)
	s.Set("b", "2", 0)
	time.Sleep(40 * time.Millisecond)
	removed := s.Sweep()
	if removed != 1 {
		t.Fatalf("expected 1 removed, got %d", removed)
	}
	if _, ok := s.Get("b"); !ok {
		t.Fatal("non-expired key should still exist")
	}
}

// ─── Concurrency / Race-Condition Tests ───────────────────────────────────────

// TestConcurrentWrites verifies no data races under parallel writers.
// Run with: go test -race ./tests/...
func TestConcurrentWrites(t *testing.T) {
	s := newStore()
	const goroutines = 100
	const opsPerG = 1000
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerG; i++ {
				key := fmt.Sprintf("key-%d-%d", id, i)
				s.Set(key, "value", 0)
				s.Get(key)
			}
		}(g)
	}
	wg.Wait()
}

func TestConcurrentIncr(t *testing.T) {
	s := newStore()
	const goroutines = 50
	const opsPerG = 200
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < opsPerG; i++ {
				s.Incr("global-counter")
			}
		}()
	}
	wg.Wait()
	val, ok := s.Get("global-counter")
	if !ok {
		t.Fatal("counter key missing")
	}
	expected := fmt.Sprintf("%d", goroutines*opsPerG)
	if val != expected {
		t.Fatalf("counter mismatch: expected %s, got %s", expected, val)
	}
}

func TestConcurrentMixedOps(t *testing.T) {
	s := newStore()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(3)
		key := fmt.Sprintf("k%d", i)
		go func() { defer wg.Done(); s.Set(key, "v", 50*time.Millisecond) }()
		go func() { defer wg.Done(); s.Get(key) }()
		go func() { defer wg.Done(); s.Del(key) }()
	}
	wg.Wait()
}
