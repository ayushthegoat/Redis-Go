package resp

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
)

var (
	crlf      = []byte("\r\n")
	nullBulk  = []byte("$-1\r\n")
	nullArray = []byte("*-1\r\n")
)

// Encoder writes RESP values to an io.Writer.
// LLD Design: Implements Buffered Serialized Stream Writing.
// To maximize I/O performance and minimize system calls (write syscalls),
// the encoder buffers outgoing RESP bytes using bufio.Writer and flushes them
// to the network socket in one batch at the end of each command execution.
// SOLID: Adheres to SRP by handling only formatting/serialization.
type Encoder struct {
	writer *bufio.Writer
}

// NewEncoder creates a new RESP encoder wrapping the provided io.Writer.
// Using a buffered writer is critical for achieving >30,000 ops/sec throughput.
func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{
		writer: bufio.NewWriter(w),
	}
}

// Encode writes a RESP value to the buffer.
func (e *Encoder) Encode(v Value) error {
	var err error
	switch v.Type {
	case TypeSimpleString:
		err = e.EncodeSimpleString(v.Str)
	case TypeError:
		err = e.EncodeErrorString(v.Str)
	case TypeInteger:
		err = e.EncodeInteger(v.Integer)
	case TypeBulkString:
		if v.Null {
			err = e.EncodeNull()
		} else {
			err = e.EncodeBulkString(v.Bulk)
		}
	case TypeArray:
		if v.Null {
			err = e.EncodeNullArray()
		} else {
			err = e.EncodeArray(v.Array)
		}
	default:
		return fmt.Errorf("unknown RESP type: %c", v.Type)
	}
	return err
}

// Flush writes any buffered data to the underlying io.Writer.
func (e *Encoder) Flush() error {
	return e.writer.Flush()
}

// EncodeSimpleString writes a Simple String (+OK\r\n).
func (e *Encoder) EncodeSimpleString(s string) error {
	if err := e.writeByte(byte(TypeSimpleString)); err != nil {
		return err
	}
	if _, err := e.writer.WriteString(s); err != nil {
		return err
	}
	return e.writeCRLF()
}

// EncodeError writes an Error value (-ERR message\r\n).
func (e *Encoder) EncodeError(err error) error {
	msg := "ERR unknown"
	if err != nil {
		msg = err.Error()
	}
	return e.EncodeErrorString(msg)
}

// EncodeErrorString writes an Error value from a string (-ERR message\r\n).
func (e *Encoder) EncodeErrorString(s string) error {
	if err := e.writeByte(byte(TypeError)); err != nil {
		return err
	}
	if _, err := e.writer.WriteString(s); err != nil {
		return err
	}
	return e.writeCRLF()
}

// EncodeInteger writes an Integer value (:1000\r\n).
func (e *Encoder) EncodeInteger(n int64) error {
	if err := e.writeByte(byte(TypeInteger)); err != nil {
		return err
	}
	if _, err := e.writer.WriteString(strconv.FormatInt(n, 10)); err != nil {
		return err
	}
	return e.writeCRLF()
}

// EncodeBulkString writes a Bulk String ($6\r\nfoobar\r\n).
func (e *Encoder) EncodeBulkString(b []byte) error {
	if b == nil {
		return e.EncodeNull()
	}
	if err := e.writeByte(byte(TypeBulkString)); err != nil {
		return err
	}
	if _, err := e.writer.WriteString(strconv.Itoa(len(b))); err != nil {
		return err
	}
	if err := e.writeCRLF(); err != nil {
		return err
	}
	if _, err := e.writer.Write(b); err != nil {
		return err
	}
	return e.writeCRLF()
}

// EncodeString writes a Go string as a Bulk String ($6\r\nfoobar\r\n).
func (e *Encoder) EncodeString(s string) error {
	return e.EncodeBulkString([]byte(s))
}

// EncodeNull writes a Null Bulk String ($-1\r\n).
func (e *Encoder) EncodeNull() error {
	_, err := e.writer.Write(nullBulk)
	return err
}

// EncodeNullArray writes a Null Array (*-1\r\n).
func (e *Encoder) EncodeNullArray() error {
	_, err := e.writer.Write(nullArray)
	return err
}

// EncodeArray writes an Array (*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n).
func (e *Encoder) EncodeArray(arr []Value) error {
	if arr == nil {
		return e.EncodeNullArray()
	}
	if err := e.writeByte(byte(TypeArray)); err != nil {
		return err
	}
	if _, err := e.writer.WriteString(strconv.Itoa(len(arr))); err != nil {
		return err
	}
	if err := e.writeCRLF(); err != nil {
		return err
	}
	for _, elem := range arr {
		if err := e.Encode(elem); err != nil {
			return err
		}
	}
	return nil
}

func (e *Encoder) writeByte(b byte) error {
	return e.writer.WriteByte(b)
}

func (e *Encoder) writeCRLF() error {
	_, err := e.writer.Write(crlf)
	return err
}
