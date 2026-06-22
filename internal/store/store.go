// Package store implements a sharded, thread-safe in-memory key-value store.
// Sharding is used to reduce lock contention: each shard owns a disjoint
// subset of the keyspace, so concurrent operations on different keys rarely
// block each other. 256 shards is chosen as a sweet-spot — it keeps the
// per-shard lock array small while giving negligible collision probability
// for typical workloads (birthday bound: ~1% at 3200 keys).
package store

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"
)

const numShards = 256

// ValueType distinguishes raw strings from list collections so the dispatcher
// can return the right type error (mirrors Redis WRONGTYPE behaviour).
type ValueType uint8

const (
	TypeString ValueType = iota
	TypeList
)

// Entry is the value wrapper stored in every shard map.
// expiresAt == 0 means "no expiry". Using int64 UnixNano lets TTL checks
// be a single atomic read compared against time.Now().UnixNano().
type Entry struct {
	Type      ValueType
	StrVal    string
	ListVal   []string
	expiresAt int64 // UnixNano; 0 = no expiry
}

// shard is one logical partition of the keyspace.
// RWMutex is embedded so callers can Lock/RLock directly on the shard.
type shard struct {
	mu   sync.RWMutex
	data map[string]*Entry
}

// Store is the top-level handle exposed to the rest of the system.
type Store struct {
	shards  [numShards]*shard
	keyCount atomic.Int64 // approximate; incremented/decremented without a lock
}

// New allocates and initialises all shards.
func New() *Store {
	s := &Store{}
	for i := 0; i < numShards; i++ {
		s.shards[i] = &shard{data: make(map[string]*Entry)}
	}
	return s
}

// getShard returns the shard responsible for key using FNV-1a.
// FNV-1a has better avalanche on short strings than FNV-1 and is faster
// than cryptographic hashes — appropriate for an internal hash table.
func (s *Store) getShard(key string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return s.shards[h.Sum32()%numShards]
}

// ─── String Operations ────────────────────────────────────────────────────────

// Set unconditionally writes a string value. ttl == 0 means no expiry.
func (s *Store) Set(key, value string, ttl time.Duration) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	_, existed := sh.data[key]
	e := &Entry{Type: TypeString, StrVal: value}
	if ttl > 0 {
		e.expiresAt = time.Now().Add(ttl).UnixNano()
	}
	sh.data[key] = e
	if !existed {
		s.keyCount.Add(1)
	}
}

// Get retrieves a string value. Returns ("", false) on miss or expiry.
func (s *Store) Get(key string) (string, bool) {
	sh := s.getShard(key)
	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()

	if !ok {
		return "", false
	}
	if isExpired(e) {
		// Lazy deletion on read — avoids holding write lock during read path.
		// The background sweeper will reclaim the slot later.
		return "", false
	}
	if e.Type != TypeString {
		return "", false
	}
	return e.StrVal, true
}

// Del removes a key. Returns true if the key existed and was deleted.
func (s *Store) Del(key string) bool {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if _, ok := sh.data[key]; !ok {
		return false
	}
	delete(sh.data, key)
	s.keyCount.Add(-1)
	return true
}

// Exists returns true if the key is present and not expired.
func (s *Store) Exists(key string) bool {
	sh := s.getShard(key)
	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()
	return ok && !isExpired(e)
}

// ─── TTL Operations ───────────────────────────────────────────────────────────

// Expire sets an absolute deadline on an existing key.
// Returns false if the key does not exist.
func (s *Store) Expire(key string, ttl time.Duration) bool {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if !ok || isExpired(e) {
		return false
	}
	e.expiresAt = time.Now().Add(ttl).UnixNano()
	return true
}

// TTL returns the remaining lifetime of a key in seconds.
// Returns -2 if the key does not exist, -1 if no expiry is set.
func (s *Store) TTL(key string) int64 {
	sh := s.getShard(key)
	sh.mu.RLock()
	e, ok := sh.data[key]
	sh.mu.RUnlock()

	if !ok || isExpired(e) {
		return -2
	}
	if e.expiresAt == 0 {
		return -1
	}
	remaining := time.Until(time.Unix(0, e.expiresAt))
	if remaining < 0 {
		return -2
	}
	return int64(remaining.Seconds())
}

// ─── Atomic Counter ───────────────────────────────────────────────────────────

// Incr atomically increments an integer stored as a string.
// If the key does not exist it is initialised to 0 before incrementing.
// Returns (newValue, nil) or (0, error) if the stored value is not an integer.
func (s *Store) Incr(key string) (int64, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if !ok || isExpired(e) {
		sh.data[key] = &Entry{Type: TypeString, StrVal: "1"}
		if !ok {
			s.keyCount.Add(1)
		}
		return 1, nil
	}
	if e.Type != TypeString {
		return 0, ErrWrongType
	}
	n, err := parseInt(e.StrVal)
	if err != nil {
		return 0, ErrNotInteger
	}
	n++
	e.StrVal = formatInt(n)
	return n, nil
}

// ─── List Operations ──────────────────────────────────────────────────────────

// LPush prepends values to a list. Returns the list length after the operation.
func (s *Store) LPush(key string, values ...string) (int, error) {
	sh := s.getShard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.data[key]
	if !ok || isExpired(e) {
		e = &Entry{Type: TypeList, ListVal: []string{}}
		sh.data[key] = e
		if !ok {
			s.keyCount.Add(1)
		}
	} else if e.Type != TypeList {
		return 0, ErrWrongType
	}
	// Prepend each value forward: LPUSH list a b c gives [c,b,a].
	// Prepending in order means last arg ends up at head.
	for _, v := range values {
		e.ListVal = append([]string{v}, e.ListVal...)
	}
	return len(e.ListVal), nil
}

// LRange returns elements from index start to stop (inclusive, 0-based).
func (s *Store) LRange(key string, start, stop int) ([]string, error) {
	sh := s.getShard(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()

	e, ok := sh.data[key]
	if !ok || isExpired(e) {
		return []string{}, nil
	}
	if e.Type != TypeList {
		return nil, ErrWrongType
	}
	l := len(e.ListVal)
	if start < 0 {
		start = max(0, l+start)
	}
	if stop < 0 {
		stop = l + stop
	}
	if stop >= l {
		stop = l - 1
	}
	if start > stop {
		return []string{}, nil
	}
	out := make([]string, stop-start+1)
	copy(out, e.ListVal[start:stop+1])
	return out, nil
}

// ─── Background Expiry Sweep ──────────────────────────────────────────────────

// Sweep iterates every shard and deletes expired entries.
// It acquires each shard's write lock briefly, releasing it before moving on,
// so long-running sweeps do not stall client reads globally.
func (s *Store) Sweep() int {
	removed := 0
	for _, sh := range s.shards {
		sh.mu.Lock()
		for k, e := range sh.data {
			if isExpired(e) {
				delete(sh.data, k)
				s.keyCount.Add(-1)
				removed++
			}
		}
		sh.mu.Unlock()
	}
	return removed
}

// ─── Snapshot / Replay Support ────────────────────────────────────────────────

// RawEntry is used by the persistence layer to iterate all live keys without
// exposing internal shard pointers.
type RawEntry struct {
	Key       string
	Value     string
	Type      ValueType
	ListVal   []string
	ExpiresAt int64
}

// Snapshot returns a consistent-enough view of the store for AOF replay
// purposes. It does NOT guarantee a point-in-time snapshot — each shard is
// read independently. That is acceptable for AOF (we replay commands, not
// snapshots).
func (s *Store) Snapshot() []RawEntry {
	var out []RawEntry
	now := time.Now().UnixNano()
	for _, sh := range s.shards {
		sh.mu.RLock()
		for k, e := range sh.data {
			if e.expiresAt > 0 && e.expiresAt <= now {
				sh.mu.RUnlock()
				continue
			}
			re := RawEntry{Key: k, Type: e.Type, ExpiresAt: e.expiresAt}
			if e.Type == TypeString {
				re.Value = e.StrVal
			} else {
				cp := make([]string, len(e.ListVal))
				copy(cp, e.ListVal)
				re.ListVal = cp
			}
			out = append(out, re)
		}
		sh.mu.RUnlock()
	}
	return out
}

// KeyCount returns the approximate number of live keys.
func (s *Store) KeyCount() int64 {
	return s.keyCount.Load()
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func isExpired(e *Entry) bool {
	return e.expiresAt > 0 && time.Now().UnixNano() > e.expiresAt
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
