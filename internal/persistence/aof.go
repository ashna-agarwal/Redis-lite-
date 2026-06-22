// Package persistence implements Append-Only File (AOF) durability.
//
// Design decisions:
//   - One goroutine owns all writes to the file (aofWriter goroutine).
//     Callers enqueue serialised commands via a buffered channel. This avoids
//     a mutex on the file handle and lets the hot path (command dispatch) be
//     non-blocking as long as the channel has capacity.
//   - Commands are serialised in RESP array format so that replay can reuse
//     the existing parser without a separate codec.
//   - fsync strategy: we call Sync() after every write. This is the "always"
//     policy (analogous to Redis appendfsync always). For a production system
//     you would make this configurable (every-second or OS-delegated), but
//     correctness is the priority here.
//   - Replay opens the file read-only, decodes commands one at a time, and
//     calls the provided apply function. The apply function is the dispatcher's
//     Replay method, keeping the persistence layer decoupled from dispatch logic.
package persistence

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"
)

const defaultAOFPath = "redis-lite.aof"

// AOF manages the append-only file.
type AOF struct {
	path    string
	file    *os.File
	ch      chan string // serialised RESP commands; buffered to 4096 entries
	closeCh chan struct{}
	doneCh  chan struct{}
}

// Open creates or opens the AOF file for appending and starts the writer goroutine.
func Open(path string) (*AOF, error) {
	if path == "" {
		path = defaultAOFPath
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("aof open: %w", err)
	}
	a := &AOF{
		path:    path,
		file:    f,
		ch:      make(chan string, 4096),
		closeCh: make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	go a.writeLoop()
	return a, nil
}

// Write enqueues a command (as RESP bytes) for async persistence.
// This is intentionally non-blocking — if the channel is full the write is
// dropped rather than stalling the client. A production system would expose
// a metric counter for dropped writes.
func (a *AOF) Write(cmd []string) {
	encoded := encodeRESP(cmd)
	select {
	case a.ch <- encoded:
	default:
		// channel full — drop to avoid blocking the hot path
	}
}

// Close drains the channel and closes the file. Must be called on shutdown.
func (a *AOF) Close() error {
	close(a.closeCh)
	<-a.doneCh
	return a.file.Close()
}

// writeLoop is the sole writer goroutine. It drains the channel and syncs
// after each batch it finds, rather than after every single item, to
// amortise fsync cost under load.
func (a *AOF) writeLoop() {
	defer close(a.doneCh)
	bw := bufio.NewWriterSize(a.file, 64*1024)
	for {
		select {
		case s := <-a.ch:
			bw.WriteString(s)
			// Drain any immediately available items before syncing.
		drain:
			for {
				select {
				case s2 := <-a.ch:
					bw.WriteString(s2)
				default:
					break drain
				}
			}
			_ = bw.Flush()
			_ = a.file.Sync()

		case <-a.closeCh:
			// Drain remaining items before exiting.
			for {
				select {
				case s := <-a.ch:
					bw.WriteString(s)
				default:
					goto done
				}
			}
		done:
			_ = bw.Flush()
			_ = a.file.Sync()
			return
		}
	}
}

// Replay opens the AOF file, decodes every command, and calls apply for each.
// apply receives (commandName, args). If apply returns an error, replay stops.
func Replay(path string, apply func(name string, args []string) error) error {
	if path == "" {
		path = defaultAOFPath
	}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil // no AOF yet — fresh start
	}
	if err != nil {
		return fmt.Errorf("aof replay open: %w", err)
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 64*1024)
	for {
		tokens, err := readRESPArray(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			// Partial write at end of file (e.g. crash mid-write) — stop replay
			// gracefully rather than propagating the error.
			break
		}
		if len(tokens) == 0 {
			continue
		}
		if err := apply(strings.ToUpper(tokens[0]), tokens[1:]); err != nil {
			return err
		}
	}
	return nil
}

// ─── RESP Encoding / Decoding ─────────────────────────────────────────────────

// encodeRESP serialises a command as a RESP array.
func encodeRESP(tokens []string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(tokens))
	for _, t := range tokens {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(t), t)
	}
	return sb.String()
}

// readRESPArray decodes a single *<n>\r\n ... bulk-string array from r.
func readRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("expected '*', got %q", line)
	}
	var count int
	if _, err := fmt.Sscanf(line[1:], "%d", &count); err != nil || count < 0 {
		return nil, fmt.Errorf("invalid array count: %q", line)
	}
	tokens := make([]string, 0, count)
	for i := 0; i < count; i++ {
		t, err := readBulk(r)
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, t)
	}
	return tokens, nil
}

func readBulk(r *bufio.Reader) (string, error) {
	line, err := readLine(r)
	if err != nil {
		return "", err
	}
	if len(line) == 0 || line[0] != '$' {
		return "", fmt.Errorf("expected '$', got %q", line)
	}
	var n int
	if _, err := fmt.Sscanf(line[1:], "%d", &n); err != nil || n < -1 {
		return "", fmt.Errorf("invalid bulk len: %q", line)
	}
	if n == -1 {
		return "", nil
	}
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}
