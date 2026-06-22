// Package expiry runs a background goroutine that periodically sweeps the
// store for expired keys. This is the "active" expiration path; the store
// also performs lazy expiration on every read.
//
// Sweep interval of 100 ms is borrowed from Redis's default active expiry
// cycle. It balances memory reclamation speed against CPU cost.
package expiry

import (
	"time"
)

const defaultSweepInterval = 100 * time.Millisecond

// Sweeper is the interface the expiry worker requires from the store.
// Keeping it minimal makes the worker testable with any compatible store mock.
type Sweeper interface {
	Sweep() int
}

// Worker runs periodic expiry sweeps.
type Worker struct {
	store    Sweeper
	interval time.Duration
	stop     chan struct{}
	done     chan struct{}
}

// New creates a Worker. interval == 0 uses defaultSweepInterval.
func New(s Sweeper, interval time.Duration) *Worker {
	if interval == 0 {
		interval = defaultSweepInterval
	}
	return &Worker{
		store:    s,
		interval: interval,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
}

// Start launches the sweep goroutine. Safe to call once.
func (w *Worker) Start() {
	go w.run()
}

// Stop signals the worker to exit and blocks until it has.
func (w *Worker) Stop() {
	close(w.stop)
	<-w.done
}

func (w *Worker) run() {
	defer close(w.done)
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			w.store.Sweep()
		case <-w.stop:
			return
		}
	}
}
