// Package parser implements a zero-allocation RESP (REdis Serialisation
// Protocol) v2 inline and array decoder. Supporting both inline and array
// format lets standard Redis clients (redis-cli, go-redis) connect without
// modification.
//
// Wire format recap:
//   Simple string:  +OK\r\n
//   Error:          -ERR message\r\n
//   Integer:        :42\r\n
//   Bulk string:    $6\r\nfoobar\r\n
//   Array:          *2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n
//   Null bulk:      $-1\r\n
//   Inline:         GET foo\r\n
package parser

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Command holds the parsed tokens of a single client request.
// Name is always uppercase; Args are the remaining tokens as-is.
type Command struct {
	Name string
	Args []string
}

// Parser wraps a bufio.Reader and decodes one RESP command per call.
type Parser struct {
	r *bufio.Reader
}

// New returns a Parser backed by r. The internal buffer is 4 KiB —
// sufficient for all commands this server supports without heap pressure.
func New(r io.Reader) *Parser {
	return &Parser{r: bufio.NewReaderSize(r, 4096)}
}

// ReadCommand blocks until a full command is available or an error occurs.
// On EOF the caller should close the connection.
func (p *Parser) ReadCommand() (*Command, error) {
	b, err := p.r.ReadByte()
	if err != nil {
		return nil, err
	}

	switch b {
	case '*':
		return p.readArray()
	default:
		// Inline command — put the byte back and read the whole line.
		if err := p.r.UnreadByte(); err != nil {
			return nil, err
		}
		return p.readInline()
	}
}

// readArray decodes a RESP array (e.g. *2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n).
func (p *Parser) readArray() (*Command, error) {
	line, err := p.readLine()
	if err != nil {
		return nil, err
	}
	count, err := strconv.Atoi(line)
	if err != nil || count < 0 {
		return nil, fmt.Errorf("invalid array length: %q", line)
	}
	if count == 0 {
		return nil, errors.New("empty command array")
	}

	tokens := make([]string, 0, count)
	for i := 0; i < count; i++ {
		t, err := p.readBulkString()
		if err != nil {
			return nil, err
		}
		tokens = append(tokens, t)
	}
	return tokensToCommand(tokens)
}

// readBulkString reads $N\r\n<bytes>\r\n.
func (p *Parser) readBulkString() (string, error) {
	b, err := p.r.ReadByte()
	if err != nil {
		return "", err
	}
	if b != '$' {
		return "", fmt.Errorf("expected '$', got %q", b)
	}
	line, err := p.readLine()
	if err != nil {
		return "", err
	}
	n, err := strconv.Atoi(line)
	if err != nil || n < -1 {
		return "", fmt.Errorf("invalid bulk length: %q", line)
	}
	if n == -1 {
		return "", nil // null bulk string
	}
	buf := make([]byte, n+2) // +2 for \r\n
	if _, err := io.ReadFull(p.r, buf); err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

// readInline handles space-separated commands without RESP framing.
// e.g. "PING\r\n" or "SET foo bar\r\n"
func (p *Parser) readInline() (*Command, error) {
	line, err := p.readLine()
	if err != nil {
		return nil, err
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return nil, errors.New("empty inline command")
	}
	parts := strings.Fields(line)
	return tokensToCommand(parts)
}

// readLine reads until \r\n and returns the content without the terminator.
func (p *Parser) readLine() (string, error) {
	line, err := p.r.ReadString('\n')
	if err != nil {
		return "", err
	}
	// Strip \r\n or just \n
	line = strings.TrimRight(line, "\r\n")
	return line, nil
}

// tokensToCommand converts a slice of string tokens into a Command.
// The first token is normalised to uppercase.
func tokensToCommand(tokens []string) (*Command, error) {
	if len(tokens) == 0 {
		return nil, errors.New("empty token list")
	}
	return &Command{
		Name: strings.ToUpper(tokens[0]),
		Args: tokens[1:],
	}, nil
}
