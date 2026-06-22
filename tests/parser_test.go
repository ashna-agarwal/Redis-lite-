package tests_test

import (
	"strings"
	"testing"

	"github.com/ashna/redis-lite/internal/parser"
)

func parse(input string) (*parser.Command, error) {
	p := parser.New(strings.NewReader(input))
	return p.ReadCommand()
}

func TestRESPArray(t *testing.T) {
	cmd, err := parse("*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Name != "GET" || len(cmd.Args) != 1 || cmd.Args[0] != "foo" {
		t.Fatalf("unexpected command: %+v", cmd)
	}
}

func TestRESPArraySet(t *testing.T) {
	cmd, err := parse("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Name != "SET" || cmd.Args[0] != "key" || cmd.Args[1] != "value" {
		t.Fatalf("unexpected: %+v", cmd)
	}
}

func TestInlineCommand(t *testing.T) {
	cmd, err := parse("PING\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Name != "PING" {
		t.Fatalf("expected PING, got %s", cmd.Name)
	}
}

func TestInlineLowercase(t *testing.T) {
	cmd, err := parse("get foo\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if cmd.Name != "GET" || cmd.Args[0] != "foo" {
		t.Fatalf("unexpected: %+v", cmd)
	}
}

func TestMultipleCommandsSequential(t *testing.T) {
	input := "*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nx\r\n"
	p := parser.New(strings.NewReader(input))
	cmds := make([]*parser.Command, 0)
	for {
		cmd, err := p.ReadCommand()
		if err != nil {
			break
		}
		cmds = append(cmds, cmd)
	}
	if len(cmds) != 2 {
		t.Fatalf("expected 2 commands, got %d", len(cmds))
	}
}
