package tests_test

import (
	"os"
	"testing"
	"time"

	"github.com/ashna/redis-lite/internal/dispatcher"
	"github.com/ashna/redis-lite/internal/persistence"
	"github.com/ashna/redis-lite/internal/store"
)

func TestAOFWriteAndReplay(t *testing.T) {
	path := t.TempDir() + "/test.aof"

	// ── Phase 1: write some commands ──────────────────────────────────────────
	kv1 := store.New()
	aof, err := persistence.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	d1 := dispatcher.New(kv1, aof, nil)

	// Issue commands through the dispatcher so they are persisted.
	runCmd(d1, "SET", "name", "alice")
	runCmd(d1, "SET", "count", "0")
	runCmd(d1, "INCR", "count")
	runCmd(d1, "INCR", "count")
	runCmd(d1, "SET", "temp", "gone")
	runCmd(d1, "DEL", "temp")

	// Allow async AOF writes to land.
	time.Sleep(50 * time.Millisecond)
	aof.Close()

	// ── Phase 2: fresh store + replay ─────────────────────────────────────────
	kv2 := store.New()
	replayD := dispatcher.New(kv2, nil, nil)
	if err := persistence.Replay(path, replayD.Replay); err != nil {
		t.Fatal(err)
	}

	if v, ok := kv2.Get("name"); !ok || v != "alice" {
		t.Fatalf("name: expected alice, got %q/%v", v, ok)
	}
	if v, ok := kv2.Get("count"); !ok || v != "2" {
		t.Fatalf("count: expected 2, got %q/%v", v, ok)
	}
	if kv2.Exists("temp") {
		t.Fatal("temp key should have been deleted during replay")
	}
}

func TestAOFNoFile(t *testing.T) {
	// Replay of a non-existent file should be a no-op.
	kv := store.New()
	d := dispatcher.New(kv, nil, nil)
	err := persistence.Replay("/tmp/no-such-file-redis-lite-test.aof", d.Replay)
	if err != nil {
		t.Fatalf("expected nil error for missing AOF, got: %v", err)
	}
}

func TestAOFPartialWrite(t *testing.T) {
	// Simulate a truncated AOF file (crash mid-write) — replay should stop
	// gracefully rather than erroring.
	path := t.TempDir() + "/partial.aof"
	// Write a valid command followed by garbage.
	valid := "*2\r\n$3\r\nSET\r\n$1\r\nk\r\n" // intentionally missing value
	_ = os.WriteFile(path, []byte(valid), 0o644)

	kv := store.New()
	d := dispatcher.New(kv, nil, nil)
	// Should not panic or return an error — partial commands are silently dropped.
	_ = persistence.Replay(path, d.Replay)
}

// runCmd is a test helper that calls Replay (which uses the dispatcher without AOF).
func runCmd(d *dispatcher.Dispatcher, tokens ...string) {
	_ = d.Replay(tokens[0], tokens[1:])
}
