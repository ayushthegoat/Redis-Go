package resp

import (
	"bufio"
	"bytes"
	"io"
	"strconv"
	"strings"

	"redis-go/pkg/errors"
)

const (
	maxBulkStringSize = 512 * 1024 * 1024 // 512 MB max bulk string
	maxArrayElements  = 1024 * 1024       // 1M max array elements
)

// Parser reads and parses RESP values from an io.Reader.
// This implements the Single Responsibility Principle (S in SOLID):
// Its sole responsibility is protocol parsing. It contains no storage, network, or business logic.
type Parser struct {
	reader *bufio.Reader
}

// NewParser creates a new RESP parser wrapping the provided io.Reader.
func NewParser(r io.Reader) *Parser {
	return &Parser{
		reader: bufio.NewReader(r),
	}
}

// Parse reads a single complete RESP value from the underlying reader.
// It supports both standard RESP protocol and inline commands (e.g., "PING\r\n").
func (p *Parser) Parse() (Value, error) {
	prefix, err := p.reader.ReadByte()
	if err != nil {
		return Value{}, err
	}

	switch Type(prefix) {
	case TypeSimpleString:
		return p.parseSimpleString()
	case TypeError:
		return p.parseError()
	case TypeInteger:
		return p.parseInteger()
	case TypeBulkString:
		return p.parseBulkString()
	case TypeArray:
		return p.parseArray()
	default:
		// Not a standard RESP prefix; treat as an inline command (e.g. from telnet/netcat or redis-cli inline)
		if err := p.reader.UnreadByte(); err != nil {
			return Value{}, err
		}
		return p.parseInlineCommand()
	}
}

// readLine reads until \r\n and strips the trailing \r\n.
func (p *Parser) readLine() ([]byte, error) {
	line, err := p.reader.ReadSlice('\n')
	if err != nil {
		if err == bufio.ErrBufferFull {
			// Line is longer than buffer; use ReadBytes or ReadString loop
			var buf bytes.Buffer
			buf.Write(line)
			for {
				more, err := p.reader.ReadSlice('\n')
				buf.Write(more)
				if err == nil {
					line = buf.Bytes()
					break
				}
				if err != bufio.ErrBufferFull {
					return nil, err
				}
			}
		} else {
			return nil, err
		}
	}

	n := len(line)
	if n < 2 || line[n-2] != '\r' || line[n-1] != '\n' {
		// Handle lone \n just in case (for lenient inline parsing)
		if n >= 1 && line[n-1] == '\n' {
			if n >= 2 && line[n-2] == '\r' {
				return line[:n-2], nil
			}
			return line[:n-1], nil
		}
		return nil, errors.ErrInvalidProtocol
	}
	return line[:n-2], nil
}

func (p *Parser) parseSimpleString() (Value, error) {
	line, err := p.readLine()
	if err != nil {
		return Value{}, err
	}
	return NewSimpleString(string(line)), nil
}

func (p *Parser) parseError() (Value, error) {
	line, err := p.readLine()
	if err != nil {
		return Value{}, err
	}
	return NewErrorString(string(line)), nil
}

func (p *Parser) parseInteger() (Value, error) {
	line, err := p.readLine()
	if err != nil {
		return Value{}, err
	}
	val, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return Value{}, errors.ErrInvalidProtocol
	}
	return NewInteger(val), nil
}

func (p *Parser) parseBulkString() (Value, error) {
	line, err := p.readLine()
	if err != nil {
		return Value{}, err
	}

	length, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return Value{}, errors.ErrInvalidProtocol
	}

	if length == -1 {
		return NewNull(), nil
	}

	if length < -1 || length > maxBulkStringSize {
		return Value{}, errors.ErrPayloadTooLarge
	}

	// Allocate buffer for bulk string plus \r\n (2 bytes)
	buf := make([]byte, length+2)
	if _, err := io.ReadFull(p.reader, buf); err != nil {
		return Value{}, err
	}

	if buf[length] != '\r' || buf[length+1] != '\n' {
		return Value{}, errors.ErrInvalidProtocol
	}

	return NewBulkString(buf[:length]), nil
}

func (p *Parser) parseArray() (Value, error) {
	line, err := p.readLine()
	if err != nil {
		return Value{}, err
	}

	count, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return Value{}, errors.ErrInvalidProtocol
	}

	if count == -1 {
		return NewNullArray(), nil
	}

	if count < -1 || count > maxArrayElements {
		return Value{}, errors.ErrPayloadTooLarge
	}

	elements := make([]Value, count)
	for i := int64(0); i < count; i++ {
		elem, err := p.Parse()
		if err != nil {
			return Value{}, err
		}
		elements[i] = elem
	}

	return NewArray(elements), nil
}

// parseInlineCommand parses commands sent without RESP array formatting (e.g., "SET foo bar\r\n").
// It splits by whitespace and handles double quotes for strings with spaces.
func (p *Parser) parseInlineCommand() (Value, error) {
	line, err := p.readLine()
	if err != nil {
		return Value{}, err
	}

	s := strings.TrimSpace(string(line))
	if len(s) == 0 {
		// Empty line; recursively read next value
		return p.Parse()
	}

	tokens := tokenizeInline(s)
	if len(tokens) == 0 {
		return p.Parse()
	}

	elements := make([]Value, len(tokens))
	for i, token := range tokens {
		elements[i] = NewString(token)
	}

	return NewArray(elements), nil
}

// tokenizeInline splits an inline command string into tokens, respecting double quotes and escapes.
func tokenizeInline(s string) []string {
	var tokens []string
	var current strings.Builder
	inQuotes := false
	escaped := false

	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			current.WriteByte(c)
			escaped = false
			continue
		}
		if c == '\\' && inQuotes {
			escaped = true
			continue
		}
		if c == '"' {
			inQuotes = !inQuotes
			continue
		}
		if c == ' ' && !inQuotes {
			if current.Len() > 0 {
				tokens = append(tokens, current.String())
				current.Reset()
			}
			continue
		}
		current.WriteByte(c)
	}
	if current.Len() > 0 {
		tokens = append(tokens, current.String())
	}
	return tokens
}
