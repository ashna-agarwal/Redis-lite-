// Package integration_test exercises the full server stack over a real TCP socket.
// Each test starts a fresh server on a random port, runs commands via a raw
// TCP connection formatted as RESP, and validates the responses.
package tests_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ashna/redis-lite/internal/dispatcher"
	"github.com/ashna/redis-lite/internal/metrics"
	"github.com/ashna/redis-lite/internal/server"
	"github.com/ashna/redis-lite/internal/store"
)

// startServer boots a server on a random free port and returns the address.
func startServer(t *testing.T) string {
	t.Helper()
	kv := store.New()
	m := metrics.NewCollector()
	d := dispatcher.New(kv, nil, m)
	srv := server.New("127.0.0.1:0", d)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	addr := srv.Addr()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	})
	return addr
}

// sendCmd writes a RESP array command and returns the response line(s).
func sendCmd(conn net.Conn, tokens ...string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(tokens))
	for _, t := range tokens {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(t), t)
	}
	conn.Write([]byte(sb.String()))

	r := bufio.NewReader(conn)
	line, _ := r.ReadString('\n')
	return strings.TrimRight(line, "\r\n")
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestIntegrationPing(t *testing.T) {
	addr := startServer(t)
	conn := dial(t, addr)
	resp := sendCmd(conn, "PING")
	if resp != "+PONG" {
		t.Fatalf("expected +PONG, got %q", resp)
	}
}

func TestIntegrationSetGet(t *testing.T) {
	addr := startServer(t)
	conn := dial(t, addr)

	resp := sendCmd(conn, "SET", "hello", "world")
	if resp != "+OK" {
		t.Fatalf("SET: expected +OK, got %q", resp)
	}

	r := bufio.NewReader(conn)
	fmt.Fprintf(conn, "*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n")
	sizeLine, _ := r.ReadString('\n')
	valueLine, _ := r.ReadString('\n')

	if strings.TrimRight(sizeLine, "\r\n") != "$5" {
		t.Fatalf("expected $5, got %q", sizeLine)
	}
	if strings.TrimRight(valueLine, "\r\n") != "world" {
		t.Fatalf("expected world, got %q", valueLine)
	}
}

func TestIntegrationDel(t *testing.T) {
	addr := startServer(t)
	conn := dial(t, addr)

	sendCmd(conn, "SET", "k", "v")
	resp := sendCmd(conn, "DEL", "k")
	if resp != ":1" {
		t.Fatalf("expected :1, got %q", resp)
	}
	resp2 := sendCmd(conn, "DEL", "k")
	if resp2 != ":0" {
		t.Fatalf("expected :0, got %q", resp2)
	}
}

func TestIntegrationIncr(t *testing.T) {
	addr := startServer(t)
	conn := dial(t, addr)

	resp1 := sendCmd(conn, "INCR", "ctr")
	resp2 := sendCmd(conn, "INCR", "ctr")
	resp3 := sendCmd(conn, "INCR", "ctr")

	if resp1 != ":1" || resp2 != ":2" || resp3 != ":3" {
		t.Fatalf("incr sequence wrong: %s %s %s", resp1, resp2, resp3)
	}
}

func TestIntegrationMultipleClients(t *testing.T) {
	addr := startServer(t)
	done := make(chan struct{}, 10)

	for i := 0; i < 10; i++ {
		go func(id int) {
			conn, _ := net.DialTimeout("tcp", addr, time.Second)
			defer conn.Close()
			key := fmt.Sprintf("concurrent-%d", id)
			sendCmd(conn, "SET", key, "val")
			sendCmd(conn, "GET", key)
			done <- struct{}{}
		}(i)
	}

	for i := 0; i < 10; i++ {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for concurrent clients")
		}
	}
}
