package resp

import (
	"bufio"
	"errors"
	"io"
	"strconv"
	"sync"
)

var errUnknownType = errors.New("unknown RESP type")

// pre-allocated byte slices for common responses
var (
	okBytes        = []byte("+OK\r\n")
	pongBytes      = []byte("+PONG\r\n")
	nullBytes      = []byte("$-1\r\n")
	nullArrayBytes = []byte("*-1\r\n")
	errPrefix      = []byte("-ERR ")
	crlf           = []byte("\r\n")
)

// Encoder with reusable buffer and buffered writer
type Encoder struct {
	writer *bufio.Writer
	buf    []byte    // reusable buffer
	pool   sync.Pool // buffer pool for large payloads
}

func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{
		writer: bufio.NewWriter(w),
		buf:    make([]byte, 0, 4096), // 4KB initial buffer
		pool: sync.Pool{
			New: func() interface{} {
				return make([]byte, 0, 8192)
			},
		},
	}
}

// EncodeSimpleString writes "+OK\r\n" - optimized for common case
func (e *Encoder) EncodeSimpleString(s string) error {
	// Fast path for common responses
	if s == "OK" {
		_, err := e.writer.Write(okBytes)
		return err
	}
	if s == "PONG" {
		_, err := e.writer.Write(pongBytes)
		return err
	}

	// General case with buffer reuse
	e.buf = e.buf[:0]
	e.buf = append(e.buf, '+')
	e.buf = append(e.buf, s...)
	e.buf = append(e.buf, '\r', '\n')
	_, err := e.writer.Write(e.buf)
	return err
}

// EncodeBulkString optimized with direct buffer writes
func (e *Encoder) EncodeBulkString(b []byte) error {
	if b == nil {
		_, err := e.writer.Write(nullBytes)
		return err
	}

	// Get buffer from pool for large payloads
	var buf []byte
	if len(b) > 1024 {
		buf = e.pool.Get().([]byte)
		defer e.pool.Put(buf)
	} else {
		buf = e.buf[:0]
	}

	// Build: $<len>\r\n<data>\r\n
	buf = append(buf, '$')
	buf = strconv.AppendInt(buf, int64(len(b)), 10)
	buf = append(buf, '\r', '\n')
	buf = append(buf, b...)
	buf = append(buf, '\r', '\n')

	_, err := e.writer.Write(buf)
	return err
}

// EncodeInteger optimized
func (e *Encoder) EncodeInteger(n int64) error {
	e.buf = e.buf[:0]
	e.buf = append(e.buf, ':')
	e.buf = strconv.AppendInt(e.buf, n, 10)
	e.buf = append(e.buf, '\r', '\n')
	_, err := e.writer.Write(e.buf)
	return err
}

// EncodeArray optimized
func (e *Encoder) EncodeArray(arr []Value) error {
	if arr == nil {
		_, err := e.writer.Write(nullArrayBytes)
		return err
	}

	// Write header: *<len>\r\n
	e.buf = e.buf[:0]
	e.buf = append(e.buf, '*')
	e.buf = strconv.AppendInt(e.buf, int64(len(arr)), 10)
	e.buf = append(e.buf, '\r', '\n')

	if _, err := e.writer.Write(e.buf); err != nil {
		return err
	}

	// Encode each element
	for _, elem := range arr {
		if err := e.Encode(elem); err != nil {
			return err
		}
	}
	return nil
}

// Encode is the main entry point
func (e *Encoder) Encode(v Value) error {
	switch v.Type {
	case TypeSimpleString:
		return e.EncodeSimpleString(v.Str)
	case TypeError:
		return e.EncodeErrorString(v.Str)
	case TypeInteger:
		return e.EncodeInteger(v.Integer)
	case TypeBulkString:
		if v.Null {
			_, err := e.writer.Write(nullBytes)
			return err
		}
		return e.EncodeBulkString(v.Bulk)
	case TypeArray:
		if v.Null {
			_, err := e.writer.Write(nullArrayBytes)
			return err
		}
		return e.EncodeArray(v.Array)
	default:
		return errUnknownType
	}
}

// EncodeErrorString optimized
func (e *Encoder) EncodeErrorString(s string) error {
	e.buf = e.buf[:0]
	e.buf = append(e.buf, '-')
	e.buf = append(e.buf, s...)
	e.buf = append(e.buf, '\r', '\n')
	_, err := e.writer.Write(e.buf)
	return err
}

// Flush writes any buffered data to the underlying io.Writer.
func (e *Encoder) Flush() error {
	return e.writer.Flush()
}
