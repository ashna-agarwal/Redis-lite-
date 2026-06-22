// Package parser — response writer lives here to keep RESP encoding/decoding
// co-located. All write methods flush immediately via the passed writer; the
// TCP handler wraps the connection in a bufio.Writer so actual syscalls are
// batched per command.
package parser

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
)

// Writer encodes RESP responses.
type Writer struct {
	w *bufio.Writer
}

// NewWriter wraps w. The caller is responsible for flushing after writing a
// complete response — typically at the end of each command handler.
func NewWriter(w io.Writer) *Writer {
	return &Writer{w: bufio.NewWriterSize(w, 4096)}
}

func (rw *Writer) Flush() error { return rw.w.Flush() }

// WriteSimpleString writes +<s>\r\n
func (rw *Writer) WriteSimpleString(s string) {
	fmt.Fprintf(rw.w, "+%s\r\n", s)
}

// WriteError writes -<msg>\r\n
func (rw *Writer) WriteError(msg string) {
	fmt.Fprintf(rw.w, "-%s\r\n", msg)
}

// WriteInteger writes :<n>\r\n
func (rw *Writer) WriteInteger(n int64) {
	fmt.Fprintf(rw.w, ":%s\r\n", strconv.FormatInt(n, 10))
}

// WriteBulkString writes $<len>\r\n<s>\r\n
func (rw *Writer) WriteBulkString(s string) {
	fmt.Fprintf(rw.w, "$%d\r\n%s\r\n", len(s), s)
}

// WriteNullBulk writes the null bulk string $-1\r\n (used for key-not-found).
func (rw *Writer) WriteNullBulk() {
	rw.w.WriteString("$-1\r\n")
}

// WriteArray writes *<len>\r\n followed by each element as a bulk string.
func (rw *Writer) WriteArray(elements []string) {
	fmt.Fprintf(rw.w, "*%d\r\n", len(elements))
	for _, e := range elements {
		rw.WriteBulkString(e)
	}
}

// WriteNullArray writes *-1\r\n
func (rw *Writer) WriteNullArray() {
	rw.w.WriteString("*-1\r\n")
}
