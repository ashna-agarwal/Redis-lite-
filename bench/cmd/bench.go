// Command bench runs a concurrent load test against a running redis-lite instance.
//
// Usage:
//
//	go run ./bench -addr :6380 -clients 50 -ops 100000 -cmd SET
//
// Flags:
//
//	-addr     server address (default :6380)
//	-clients  concurrent client goroutines (default 50)
//	-ops      total operations to perform (default 100000)
//	-cmd      command to benchmark: SET | GET | INCR | PING (default SET)
//	-keyspace number of distinct keys (default 10000)
package main

import (
	"bufio"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", ":6380", "server address")
	clients := flag.Int("clients", 50, "concurrent clients")
	totalOps := flag.Int("ops", 100_000, "total operations")
	cmd := flag.String("cmd", "SET", "command: SET GET INCR PING")
	keyspace := flag.Int("keyspace", 10_000, "distinct key count")
	flag.Parse()

	fmt.Printf("redis-lite bench — cmd=%s clients=%d ops=%d keyspace=%d addr=%s\n\n",
		*cmd, *clients, *totalOps, *keyspace, *addr)

	// Warmup: pre-populate keys so GET benchmarks have something to read.
	if *cmd == "GET" {
		warmup(*addr, *keyspace)
	}

	opsPerClient := *totalOps / *clients
	latencies := make([]int64, 0, *totalOps) // nanoseconds
	var mu sync.Mutex
	var errors atomic.Int64
	var wg sync.WaitGroup

	start := time.Now()

	for c := 0; c < *clients; c++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()

			conn, err := net.DialTimeout("tcp", *addr, 5*time.Second)
			if err != nil {
				fmt.Fprintf(os.Stderr, "dial error: %v\n", err)
				errors.Add(int64(opsPerClient))
				return
			}
			defer conn.Close()
			r := bufio.NewReader(conn)

			local := make([]int64, 0, opsPerClient)
			for i := 0; i < opsPerClient; i++ {
				key := fmt.Sprintf("bench:key:%d", rand.Intn(*keyspace))
				t0 := time.Now()
				sendBench(conn, r, *cmd, key)
				local = append(local, time.Since(t0).Nanoseconds())
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}(c)
	}

	wg.Wait()
	elapsed := time.Since(start)

	printReport(*cmd, elapsed, latencies, errors.Load())
}

func warmup(addr string, keyspace int) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "warmup dial error: %v\n", err)
		return
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	for i := 0; i < keyspace; i++ {
		key := fmt.Sprintf("bench:key:%d", i)
		val := fmt.Sprintf("val:%d", i)
		sendSetRaw(conn, r, key, val)
	}
	fmt.Printf("warmup complete: %d keys\n", keyspace)
}

func sendBench(conn net.Conn, r *bufio.Reader, cmd, key string) {
	switch cmd {
	case "SET":
		sendSetRaw(conn, r, key, "bench-value")
	case "GET":
		sendRaw(conn, r, "GET", key)
	case "INCR":
		sendRaw(conn, r, "INCR", key)
	case "PING":
		sendRaw(conn, r, "PING")
	}
}

func sendSetRaw(conn net.Conn, r *bufio.Reader, key, val string) {
	fmt.Fprintf(conn, "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
		len(key), key, len(val), val)
	r.ReadString('\n') // consume "+OK\r\n"
}

func sendRaw(conn net.Conn, r *bufio.Reader, tokens ...string) {
	fmt.Fprintf(conn, "*%d\r\n", len(tokens))
	for _, t := range tokens {
		fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(t), t)
	}
	r.ReadString('\n') // consume response first line
}

func printReport(cmd string, elapsed time.Duration, latencies []int64, errs int64) {
	if len(latencies) == 0 {
		fmt.Println("no results recorded")
		return
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	n := int64(len(latencies))
	var sum int64
	for _, l := range latencies {
		sum += l
	}

	p := func(pct float64) float64 {
		idx := int(float64(n)*pct/100) - 1
		if idx < 0 {
			idx = 0
		}
		return float64(latencies[idx]) / 1e3 // µs
	}

	opsPerSec := float64(n) / elapsed.Seconds()
	fmt.Printf("─────────────────────────────────────────\n")
	fmt.Printf("Command:      %s\n", cmd)
	fmt.Printf("Total ops:    %d\n", n)
	fmt.Printf("Errors:       %d\n", errs)
	fmt.Printf("Duration:     %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Throughput:   %.0f ops/sec\n", opsPerSec)
	fmt.Printf("Avg latency:  %.2f µs\n", float64(sum)/float64(n)/1e3)
	fmt.Printf("P50 latency:  %.2f µs\n", p(50))
	fmt.Printf("P95 latency:  %.2f µs\n", p(95))
	fmt.Printf("P99 latency:  %.2f µs\n", p(99))
	fmt.Printf("P99.9 latency:%.2f µs\n", p(99.9))
	fmt.Printf("Min latency:  %.2f µs\n", float64(latencies[0])/1e3)
	fmt.Printf("Max latency:  %.2f µs\n", float64(latencies[n-1])/1e3)
	fmt.Printf("─────────────────────────────────────────\n")
}
