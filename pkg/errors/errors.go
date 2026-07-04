package errors

import (
	"errors"
	"fmt"
)

// Forward standard library errors functions so importing this package doesn't shadow errors.Is/As/New
var (
	Is     = errors.Is
	As     = errors.As
	New    = errors.New
	Unwrap = errors.Unwrap
)

var (
	// Standard Redis protocol errors
	ErrUnknownCommand    = errors.New("ERR unknown command")
	ErrWrongType         = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrWrongArgCount     = errors.New("ERR wrong number of arguments for command")
	ErrSyntax            = errors.New("ERR syntax error")
	ErrNotInteger        = errors.New("ERR value is not an integer or out of range")
	ErrNotFloat          = errors.New("ERR value is not a valid float")
	ErrNoKey             = errors.New("ERR no such key")
	ErrIndexOutOfRange   = errors.New("ERR index out of range")
	ErrDBIndexOutOfRange = errors.New("ERR DB index is out of range")
	ErrClosed            = errors.New("ERR connection closed")
	ErrQuit              = errors.New("ERR quit")
	ErrLoading           = errors.New("LOADING Redis is loading the dataset in memory")
	ErrMaxMemory         = errors.New("OOM command not allowed when used memory > 'maxmemory'")
	
	// Transaction errors
	ErrInMulti           = errors.New("ERR MULTI calls can not be nested")
	ErrNoMulti           = errors.New("ERR EXEC without MULTI")
	ErrNoDiscard         = errors.New("ERR DISCARD without MULTI")
	ErrCrossSlot         = errors.New("CROSSSLOT Keys in request don't hash to the same slot")
	ErrExecAborted       = errors.New("EXECABORT Transaction discarded because of previous errors")

	// Internal/Protocol errors
	ErrInvalidProtocol   = errors.New("ERR invalid RESP protocol")
	ErrPayloadTooLarge   = errors.New("ERR payload too large")
)

// WrongArgCountErr generates a formatted wrong argument count error for a specific command.
func WrongArgCountErr(cmd string) error {
	return fmt.Errorf("ERR wrong number of arguments for '%s' command", cmd)
}

// UnknownCommandErr generates a formatted unknown command error.
func UnknownCommandErr(cmd string) error {
	return fmt.Errorf("ERR unknown command '%s'", cmd)
}

// SyntaxErr generates a syntax error with optional detail.
func SyntaxErr(detail string) error {
	if detail == "" {
		return ErrSyntax
	}
	return fmt.Errorf("ERR syntax error: %s", detail)
}
