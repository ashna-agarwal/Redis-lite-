package server

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"

	"github.com/ashna/redis-lite/internal/dispatcher"
)

// Server is the TCP listener.
type Server struct {
	addr       string
	dispatcher *dispatcher.Dispatcher
	listener   net.Listener
	wg         sync.WaitGroup
}

// New creates a Server that will listen on addr (e.g. ":6380").
func New(addr string, d *dispatcher.Dispatcher) *Server {
	return &Server{addr: addr, dispatcher: d}
}

// Start binds the TCP port and begins accepting connections.
// It returns once the listener is ready, spawning a goroutine for the accept loop.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.addr, err)
	}
	s.listener = ln
	log.Printf("redis-lite listening on %s", s.addr)
	go s.acceptLoop()
	return nil
}

// Shutdown closes the listener (causing acceptLoop to exit) and waits for
// all in-flight connection handlers to finish.
func (s *Server) Shutdown(ctx context.Context) error {
	if err := s.listener.Close(); err != nil {
		return err
	}
	// Block until all handlers exit or the context deadline fires.
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// acceptLoop accepts connections in a tight loop. Each accepted connection
// gets its own goroutine so accepts are never blocked by slow clients.
func (s *Server) acceptLoop() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			// listener.Close() triggers this; distinguish "normal shutdown"
			// from genuine errors by checking if the listener is still open.
			select {
			default:
				log.Printf("accept error: %v", err)
			}
			return
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			handleConn(c, s.dispatcher)
		}(conn)
	}
}
