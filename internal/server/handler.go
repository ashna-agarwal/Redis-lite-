// Package server contains the TCP listener and per-connection handler.
package server

import (
	"errors"
	"io"
	"log"
	"net"

	"github.com/ashna/redis-lite/internal/dispatcher"
	"github.com/ashna/redis-lite/internal/parser"
)

// handleConn manages the full lifecycle of a single client connection.
// It runs in its own goroutine (spawned by the listener loop).
//
// Design: each connection gets its own parser and response writer backed by
// the net.Conn. Because each conn is independent there is no shared state
// at this layer — the store handles its own synchronisation.
func handleConn(conn net.Conn, d *dispatcher.Dispatcher) {
	defer func() {
		conn.Close()
		log.Printf("client disconnected: %s", conn.RemoteAddr())
	}()

	log.Printf("client connected: %s", conn.RemoteAddr())

	p := parser.New(conn)
	w := parser.NewWriter(conn)

	for {
		cmd, err := p.ReadCommand()
		if err != nil {
			if errors.Is(err, io.EOF) || isConnReset(err) {
				return
			}
			// Send a protocol error back to the client so it can recover.
			w.WriteError("ERR protocol error: " + err.Error())
			_ = w.Flush()
			return
		}

		d.Dispatch(cmd, w)

		if err := w.Flush(); err != nil {
			// Network write failed — connection is broken.
			return
		}
	}
}

func isConnReset(err error) bool {
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return true
	}
	return false
}
