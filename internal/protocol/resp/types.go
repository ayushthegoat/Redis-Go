package resp

import (
	"fmt"
	"strings"
)

// Type represents the RESP data type prefix byte.
type Type byte

const (
	TypeSimpleString Type = '+'
	TypeError        Type = '-'
	TypeInteger      Type = ':'
	TypeBulkString   Type = '$'
	TypeArray        Type = '*'
	TypeNull         Type = '_' // Used internally for Null Bulk String or Null Array
)

// Value represents any RESP parsed value or response payload.
// LLD Design: Implements the Variant / Tagged Union Pattern in Go.
// RESP supports different data types (Strings, Integers, Arrays, Errors, Nulls).
// We represent them using a single Value struct with Type and Null tags,
// which is memory efficient and avoids runtime type assertions.
type Value struct {
	Type    Type
	Str     string
	Integer int64
	Bulk    []byte
	Array   []Value
	Null    bool
}

// NewSimpleString creates a RESP Simple String value (+OK\r\n).
func NewSimpleString(s string) Value {
	return Value{Type: TypeSimpleString, Str: s}
}

// NewError creates a RESP Error value (-ERR message\r\n).
func NewError(err error) Value {
	if err == nil {
		return Value{Type: TypeError, Str: "ERR unknown"}
	}
	return Value{Type: TypeError, Str: err.Error()}
}

// NewErrorString creates a RESP Error value from a string message.
func NewErrorString(s string) Value {
	return Value{Type: TypeError, Str: s}
}

// NewInteger creates a RESP Integer value (:1000\r\n).
func NewInteger(n int64) Value {
	return Value{Type: TypeInteger, Integer: n}
}

// NewBulkString creates a RESP Bulk String value ($6\r\nfoobar\r\n).
func NewBulkString(b []byte) Value {
	if b == nil {
		return Value{Type: TypeBulkString, Null: true}
	}
	return Value{Type: TypeBulkString, Bulk: b}
}

// NewString creates a RESP Bulk String value from a Go string.
func NewString(s string) Value {
	return Value{Type: TypeBulkString, Bulk: []byte(s)}
}

// NewNull creates a RESP Null Bulk String value ($-1\r\n).
func NewNull() Value {
	return Value{Type: TypeBulkString, Null: true}
}

// NewNullArray creates a RESP Null Array value (*-1\r\n).
func NewNullArray() Value {
	return Value{Type: TypeArray, Null: true}
}

// NewArray creates a RESP Array value (*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n).
func NewArray(arr []Value) Value {
	if arr == nil {
		return Value{Type: TypeArray, Null: true}
	}
	return Value{Type: TypeArray, Array: arr}
}

// String returns a debug string representation of the RESP value.
func (v Value) String() string {
	switch v.Type {
	case TypeSimpleString:
		return fmt.Sprintf("+%s", v.Str)
	case TypeError:
		return fmt.Sprintf("-%s", v.Str)
	case TypeInteger:
		return fmt.Sprintf(":%d", v.Integer)
	case TypeBulkString:
		if v.Null {
			return "$-1"
		}
		return fmt.Sprintf("$%d:%q", len(v.Bulk), string(v.Bulk))
	case TypeArray:
		if v.Null {
			return "*-1"
		}
		var b strings.Builder
		b.WriteString(fmt.Sprintf("*%d[", len(v.Array)))
		for i, elem := range v.Array {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(elem.String())
		}
		b.WriteString("]")
		return b.String()
	default:
		return "unknown"
	}
}

// ToBytes returns the string content as bytes regardless of whether it is simple string or bulk string.
func (v Value) ToBytes() []byte {
	if v.Type == TypeBulkString {
		return v.Bulk
	}
	return []byte(v.Str)
}

// ToString returns the string representation of simple string or bulk string.
func (v Value) ToString() string {
	if v.Type == TypeBulkString {
		return string(v.Bulk)
	}
	return v.Str
}
