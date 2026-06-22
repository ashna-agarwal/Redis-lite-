// Package dispatcher maps command names to handler functions and executes them.
// It is the single point that connects the parser, the store, the persistence
// layer, and the response writer — making each of those components testable
// in isolation.
//
// Write-commands (SET, DEL, EXPIRE, INCR, LPUSH) are persisted to the AOF
// before their response is sent. Read-commands are not persisted.
package dispatcher

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ashna/redis-lite/internal/metrics"
	"github.com/ashna/redis-lite/internal/parser"
	"github.com/ashna/redis-lite/internal/persistence"
	"github.com/ashna/redis-lite/internal/store"
)

// Dispatcher holds references to the shared store and AOF writer.
type Dispatcher struct {
	store   *store.Store
	aof     *persistence.AOF
	metrics *metrics.Collector
}

// New creates a Dispatcher. aof may be nil (disables persistence).
func New(s *store.Store, aof *persistence.AOF, m *metrics.Collector) *Dispatcher {
	return &Dispatcher{store: s, aof: aof, metrics: m}
}

// Dispatch executes cmd and writes the response to w.
// It records command latency via the metrics collector.
func (d *Dispatcher) Dispatch(cmd *parser.Command, w *parser.Writer) {
	start := time.Now()
	d.dispatch(cmd, w)
	if d.metrics != nil {
		d.metrics.Record(cmd.Name, time.Since(start))
	}
}

func (d *Dispatcher) dispatch(cmd *parser.Command, w *parser.Writer) {
	switch cmd.Name {
	case "PING":
		d.handlePing(cmd, w)
	case "SET":
		d.handleSet(cmd, w)
	case "GET":
		d.handleGet(cmd, w)
	case "DEL":
		d.handleDel(cmd, w)
	case "EXPIRE":
		d.handleExpire(cmd, w)
	case "TTL":
		d.handleTTL(cmd, w)
	case "INCR":
		d.handleIncr(cmd, w)
	case "EXISTS":
		d.handleExists(cmd, w)
	case "LPUSH":
		d.handleLPush(cmd, w)
	case "LRANGE":
		d.handleLRange(cmd, w)
	case "COMMAND":
		// redis-cli sends COMMAND DOCS on startup; acknowledge silently.
		w.WriteArray([]string{})
	default:
		w.WriteError(fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(cmd.Name)))
	}
}

// ─── Handlers ─────────────────────────────────────────────────────────────────

func (d *Dispatcher) handlePing(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) == 0 {
		w.WriteSimpleString("PONG")
	} else {
		w.WriteBulkString(cmd.Args[0])
	}
}

func (d *Dispatcher) handleSet(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) < 2 {
		w.WriteError("ERR wrong number of arguments for 'set' command")
		return
	}
	key, val := cmd.Args[0], cmd.Args[1]
	var ttl time.Duration

	// Optional EX <seconds> suffix.
	if len(cmd.Args) >= 4 && strings.ToUpper(cmd.Args[2]) == "EX" {
		secs, err := strconv.ParseInt(cmd.Args[3], 10, 64)
		if err != nil || secs <= 0 {
			w.WriteError("ERR invalid expire time in 'set' command")
			return
		}
		ttl = time.Duration(secs) * time.Second
	}

	d.store.Set(key, val, ttl)
	d.persist("SET", key, val)
	if ttl > 0 {
		d.persist("EXPIRE", key, strconv.FormatInt(int64(ttl.Seconds()), 10))
	}
	w.WriteSimpleString("OK")
}

func (d *Dispatcher) handleGet(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) != 1 {
		w.WriteError("ERR wrong number of arguments for 'get' command")
		return
	}
	val, ok := d.store.Get(cmd.Args[0])
	if !ok {
		w.WriteNullBulk()
	} else {
		w.WriteBulkString(val)
	}
}

func (d *Dispatcher) handleDel(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) == 0 {
		w.WriteError("ERR wrong number of arguments for 'del' command")
		return
	}
	var deleted int64
	for _, key := range cmd.Args {
		if d.store.Del(key) {
			d.persist("DEL", key)
			deleted++
		}
	}
	w.WriteInteger(deleted)
}

func (d *Dispatcher) handleExpire(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) != 2 {
		w.WriteError("ERR wrong number of arguments for 'expire' command")
		return
	}
	secs, err := strconv.ParseInt(cmd.Args[1], 10, 64)
	if err != nil || secs <= 0 {
		w.WriteError("ERR invalid expire time")
		return
	}
	ok := d.store.Expire(cmd.Args[0], time.Duration(secs)*time.Second)
	if ok {
		d.persist("EXPIRE", cmd.Args[0], cmd.Args[1])
		w.WriteInteger(1)
	} else {
		w.WriteInteger(0)
	}
}

func (d *Dispatcher) handleTTL(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) != 1 {
		w.WriteError("ERR wrong number of arguments for 'ttl' command")
		return
	}
	w.WriteInteger(d.store.TTL(cmd.Args[0]))
}

func (d *Dispatcher) handleIncr(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) != 1 {
		w.WriteError("ERR wrong number of arguments for 'incr' command")
		return
	}
	n, err := d.store.Incr(cmd.Args[0])
	if err != nil {
		w.WriteError(err.Error())
		return
	}
	d.persist("INCR", cmd.Args[0])
	w.WriteInteger(n)
}

func (d *Dispatcher) handleExists(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) == 0 {
		w.WriteError("ERR wrong number of arguments for 'exists' command")
		return
	}
	var count int64
	for _, key := range cmd.Args {
		if d.store.Exists(key) {
			count++
		}
	}
	w.WriteInteger(count)
}

func (d *Dispatcher) handleLPush(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) < 2 {
		w.WriteError("ERR wrong number of arguments for 'lpush' command")
		return
	}
	n, err := d.store.LPush(cmd.Args[0], cmd.Args[1:]...)
	if err != nil {
		w.WriteError(err.Error())
		return
	}
	args := append([]string{cmd.Args[0]}, cmd.Args[1:]...)
	d.persist(append([]string{"LPUSH"}, args...)...)
	w.WriteInteger(int64(n))
}

func (d *Dispatcher) handleLRange(cmd *parser.Command, w *parser.Writer) {
	if len(cmd.Args) != 3 {
		w.WriteError("ERR wrong number of arguments for 'lrange' command")
		return
	}
	start, err1 := strconv.Atoi(cmd.Args[1])
	stop, err2 := strconv.Atoi(cmd.Args[2])
	if err1 != nil || err2 != nil {
		w.WriteError("ERR value is not an integer or out of range")
		return
	}
	vals, err := d.store.LRange(cmd.Args[0], start, stop)
	if err != nil {
		w.WriteError(err.Error())
		return
	}
	w.WriteArray(vals)
}

// ─── AOF Helpers ──────────────────────────────────────────────────────────────

// persist enqueues tokens for async AOF write.
func (d *Dispatcher) persist(tokens ...string) {
	if d.aof != nil {
		d.aof.Write(tokens)
	}
}

// Replay is called during startup to re-apply a single AOF command to the store.
// It intentionally does NOT write to the AOF again (would double-persist).
func (d *Dispatcher) Replay(name string, args []string) error {
	cmd := &parser.Command{Name: name, Args: args}
	nopWriter := parser.NewWriter(&discardWriter{})
	d.dispatch(cmd, nopWriter)
	return nil
}

// discardWriter satisfies io.Writer by doing nothing.
type discardWriter struct{}

func (*discardWriter) Write(p []byte) (int, error) { return len(p), nil }
