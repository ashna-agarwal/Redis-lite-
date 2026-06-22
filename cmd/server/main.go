// Command redis-lite starts the key-value server.
// Flags:
//
//	-addr  TCP listen address (default :6380)
//	-aof   AOF file path      (default redis-lite.aof)
//	-no-aof disable AOF persistence
//	-sweep background sweep interval (default 100ms)
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ashna/redis-lite/internal/dispatcher"
	"github.com/ashna/redis-lite/internal/expiry"
	"github.com/ashna/redis-lite/internal/metrics"
	"github.com/ashna/redis-lite/internal/persistence"
	"github.com/ashna/redis-lite/internal/server"
	"github.com/ashna/redis-lite/internal/store"
)

func main() {
	addr := flag.String("addr", ":6380", "TCP listen address")
	aofPath := flag.String("aof", "redis-lite.aof", "AOF file path")
	noAOF := flag.Bool("no-aof", false, "disable AOF persistence")
	sweepInterval := flag.Duration("sweep", 100*time.Millisecond, "expiry sweep interval")
	flag.Parse()

	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	// ── 1. Store ──────────────────────────────────────────────────────────────
	kv := store.New()

	// ── 2. AOF Recovery ───────────────────────────────────────────────────────
	// We need a dispatcher without an AOF writer for replay (to avoid
	// double-persisting replayed commands).
	m := metrics.NewCollector()
	replayDispatcher := dispatcher.New(kv, nil, nil)

	if !*noAOF {
		log.Printf("replaying AOF from %s ...", *aofPath)
		start := time.Now()
		if err := persistence.Replay(*aofPath, replayDispatcher.Replay); err != nil {
			log.Fatalf("AOF replay failed: %v", err)
		}
		log.Printf("AOF replay complete in %v, %d keys loaded", time.Since(start), kv.KeyCount())
	}

	// ── 3. AOF Writer ─────────────────────────────────────────────────────────
	var aof *persistence.AOF
	if !*noAOF {
		var err error
		if aof, err = persistence.Open(*aofPath); err != nil {
			log.Fatalf("AOF open: %v", err)
		}
	}

	// ── 4. Dispatcher ─────────────────────────────────────────────────────────
	d := dispatcher.New(kv, aof, m)

	// ── 5. Expiry Worker ──────────────────────────────────────────────────────
	expiryWorker := expiry.New(kv, *sweepInterval)
	expiryWorker.Start()

	// ── 6. TCP Server ─────────────────────────────────────────────────────────
	srv := server.New(*addr, d)
	if err := srv.Start(); err != nil {
		log.Fatalf("server start: %v", err)
	}

	// ── 7. Graceful Shutdown ──────────────────────────────────────────────────
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("shutting down ...")
	expiryWorker.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown error: %v", err)
	}

	if aof != nil {
		if err := aof.Close(); err != nil {
			log.Printf("AOF close error: %v", err)
		}
	}

	log.Println("final performance metrics:")
	m.Print(os.Stdout)
	log.Println("bye.")
}
