package storage

import (
	"context"
	"time"
)

// DataType represents the Redis data type of a stored object.
type DataType string

const (
	TypeString DataType = "string"
	TypeList   DataType = "list"
	TypeSet    DataType = "set"
	TypeHash   DataType = "hash"
)

// Object represents a stored value in Redis.
type Object struct {
	Type      DataType
	Value     interface{} // []byte for String, *list.List for List, etc.
	ExpiresAt time.Time   // Zero time if persistent (no TTL)
}

// IsExpired checks if the object has expired at the given reference time.
func (o *Object) IsExpired(now time.Time) bool {
	if o.ExpiresAt.IsZero() {
		return false
	}
	return now.After(o.ExpiresAt)
}

// Clone returns a shallow/deep copy of the Object suitable for background RDB serialization.
func (o *Object) Clone() *Object {
	if o == nil {
		return nil
	}
	clone := &Object{
		Type:      o.Type,
		ExpiresAt: o.ExpiresAt,
	}
	switch o.Type {
	case TypeString:
		if b, ok := o.Value.([]byte); ok {
			buf := make([]byte, len(b))
			copy(buf, b)
			clone.Value = buf
		} else if s, ok := o.Value.(string); ok {
			clone.Value = []byte(s)
		}
	// Note: List, Set, Hash cloning will be handled by their respective data types in Phase 2
	default:
		clone.Value = o.Value
	}
	return clone
}

// SnapshotEntry represents a single key-value entry sent to the RDB writer during background saving.
type SnapshotEntry struct {
	DB  int
	Key string
	Obj *Object
}

// SnapshotRequest initiates a non-blocking background snapshot across shards.
type SnapshotRequest struct {
	EntryChan chan<- SnapshotEntry
	DoneChan  chan<- bool
}

// WaitResult represents the result sent to a blocked client (BLPOP/BRPOP).
type WaitResult struct {
	Key   string
	Value []byte
}

// Waiter represents a blocked client waiting for an element on a list.
type Waiter struct {
	RespChan chan<- WaitResult
	Ctx      context.Context
}
