package resp_test

import (
	"bytes"
	"strings"
	"testing"

	"redis-go/internal/protocol/resp"
)

func TestParser_RESP(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected resp.Value
	}{
		{
			name:     "Simple String",
			input:    "+OK\r\n",
			expected: resp.NewSimpleString("OK"),
		},
		{
			name:     "Error String",
			input:    "-ERR unknown command\r\n",
			expected: resp.NewErrorString("ERR unknown command"),
		},
		{
			name:     "Integer Positive",
			input:    ":1000\r\n",
			expected: resp.NewInteger(1000),
		},
		{
			name:     "Integer Negative",
			input:    ":-42\r\n",
			expected: resp.NewInteger(-42),
		},
		{
			name:     "Bulk String",
			input:    "$6\r\nfoobar\r\n",
			expected: resp.NewString("foobar"),
		},
		{
			name:     "Null Bulk String",
			input:    "$-1\r\n",
			expected: resp.NewNull(),
		},
		{
			name:     "Array",
			input:    "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
			expected: resp.NewArray([]resp.Value{resp.NewString("foo"), resp.NewString("bar")}),
		},
		{
			name:     "Null Array",
			input:    "*-1\r\n",
			expected: resp.NewNullArray(),
		},
		{
			name:     "Empty Array",
			input:    "*0\r\n",
			expected: resp.NewArray([]resp.Value{}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := resp.NewParser(strings.NewReader(tt.input))
			val, err := p.Parse()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if val.Type != tt.expected.Type {
				t.Errorf("expected type %c, got %c", tt.expected.Type, val.Type)
			}
			if val.String() != tt.expected.String() {
				t.Errorf("expected string %s, got %s", tt.expected.String(), val.String())
			}
		})
	}
}

func TestParser_Inline(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected []string
	}{
		{
			name:     "Simple inline",
			input:    "PING\r\n",
			expected: []string{"PING"},
		},
		{
			name:     "Inline with arguments",
			input:    "SET foo bar\r\n",
			expected: []string{"SET", "foo", "bar"},
		},
		{
			name:     "Inline with quoted strings",
			input:    "SET key \"hello world with spaces\"\r\n",
			expected: []string{"SET", "key", "hello world with spaces"},
		},
		{
			name:     "Inline with newline only",
			input:    "GET mykey\n",
			expected: []string{"GET", "mykey"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := resp.NewParser(strings.NewReader(tt.input))
			val, err := p.Parse()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if val.Type != resp.TypeArray {
				t.Fatalf("expected array type, got %c", val.Type)
			}
			if len(val.Array) != len(tt.expected) {
				t.Fatalf("expected %d elements, got %d", len(tt.expected), len(val.Array))
			}
			for i, exp := range tt.expected {
				if val.Array[i].ToString() != exp {
					t.Errorf("elem %d: expected %q, got %q", i, exp, val.Array[i].ToString())
				}
			}
		})
	}
}

func TestEncoder(t *testing.T) {
	tests := []struct {
		name     string
		input    resp.Value
		expected string
	}{
		{
			name:     "Simple String",
			input:    resp.NewSimpleString("OK"),
			expected: "+OK\r\n",
		},
		{
			name:     "Error String",
			input:    resp.NewErrorString("ERR unknown command"),
			expected: "-ERR unknown command\r\n",
		},
		{
			name:     "Integer",
			input:    resp.NewInteger(1000),
			expected: ":1000\r\n",
		},
		{
			name:     "Bulk String",
			input:    resp.NewString("foobar"),
			expected: "$6\r\nfoobar\r\n",
		},
		{
			name:     "Null Bulk String",
			input:    resp.NewNull(),
			expected: "$-1\r\n",
		},
		{
			name:     "Array",
			input:    resp.NewArray([]resp.Value{resp.NewString("foo"), resp.NewString("bar")}),
			expected: "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
		},
		{
			name:     "Null Array",
			input:    resp.NewNullArray(),
			expected: "*-1\r\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			e := resp.NewEncoder(&buf)
			if err := e.Encode(tt.input); err != nil {
				t.Fatalf("unexpected encode error: %v", err)
			}
			if err := e.Flush(); err != nil {
				t.Fatalf("unexpected flush error: %v", err)
			}
			if buf.String() != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, buf.String())
			}
		})
	}
}
