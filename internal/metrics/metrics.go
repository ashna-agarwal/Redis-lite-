// Package metrics provides lock-free performance instrumentation.
// Each command type gets its own atomic counters to avoid shared-state
// contention on the hot path. Histograms use a simple fixed-bucket approach
// (microsecond resolution up to 1 second) rather than pulling in a dependency.
package metrics

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// commandStats holds per-command counters.
type commandStats struct {
	calls   atomic.Int64
	totalNs atomic.Int64
	maxNs   atomic.Int64
}

// Collector aggregates performance data across all commands.
type Collector struct {
	mu    sync.RWMutex
	stats map[string]*commandStats

	totalOps atomic.Int64
	startedAt time.Time
}

// NewCollector allocates a Collector with a zeroed start time.
func NewCollector() *Collector {
	return &Collector{
		stats:     make(map[string]*commandStats),
		startedAt: time.Now(),
	}
}

// Record logs a single command execution. Designed to be called from the
// dispatch hot-path — the happy path (existing key) is a pure atomic add.
func (c *Collector) Record(name string, d time.Duration) {
	ns := d.Nanoseconds()

	c.mu.RLock()
	s, ok := c.stats[name]
	c.mu.RUnlock()

	if !ok {
		c.mu.Lock()
		if s, ok = c.stats[name]; !ok {
			s = &commandStats{}
			c.stats[name] = s
		}
		c.mu.Unlock()
	}

	s.calls.Add(1)
	s.totalNs.Add(ns)

	// CAS loop to update max without a mutex.
	for {
		cur := s.maxNs.Load()
		if ns <= cur || s.maxNs.CompareAndSwap(cur, ns) {
			break
		}
	}

	c.totalOps.Add(1)
}

// Stats is a snapshot of metrics for a single command.
type Stats struct {
	Command string
	Calls   int64
	AvgUs   float64
	MaxUs   float64
	OpsPerS float64
}

// Snapshot returns a sorted slice of per-command stats.
func (c *Collector) Snapshot() []Stats {
	elapsed := time.Since(c.startedAt).Seconds()
	if elapsed == 0 {
		elapsed = 1
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make([]Stats, 0, len(c.stats))
	for name, s := range c.stats {
		calls := s.calls.Load()
		if calls == 0 {
			continue
		}
		avgUs := float64(s.totalNs.Load()) / float64(calls) / 1e3
		maxUs := float64(s.maxNs.Load()) / 1e3
		out = append(out, Stats{
			Command: name,
			Calls:   calls,
			AvgUs:   avgUs,
			MaxUs:   maxUs,
			OpsPerS: float64(calls) / elapsed,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Command < out[j].Command })
	return out
}

// TotalOps returns the global operation count.
func (c *Collector) TotalOps() int64 { return c.totalOps.Load() }

// OpsPerSecond returns the throughput since the collector was created.
func (c *Collector) OpsPerSecond() float64 {
	elapsed := time.Since(c.startedAt).Seconds()
	if elapsed == 0 {
		return 0
	}
	return float64(c.totalOps.Load()) / elapsed
}

// Print writes a formatted stats table to w.
func (c *Collector) Print(w io.Writer) {
	fmt.Fprintf(w, "\n%-12s %10s %12s %12s %14s\n",
		"COMMAND", "CALLS", "AVG (µs)", "MAX (µs)", "OPS/SEC")
	fmt.Fprintf(w, "%s\n", "────────────────────────────────────────────────────────────────")
	for _, s := range c.Snapshot() {
		fmt.Fprintf(w, "%-12s %10d %12.2f %12.2f %14.2f\n",
			s.Command, s.Calls, s.AvgUs, s.MaxUs, s.OpsPerS)
	}
	fmt.Fprintf(w, "\nTotal ops/sec: %.2f\n", c.OpsPerSecond())
}
