package data

import (
	"container/list"
	"context"
	"strconv"
	"time"

	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage"
	"redis-go/internal/storage/shard"
	"redis-go/pkg/errors"
)

// ListWrapper wraps standard container/list.List and implements Cloning.
type ListWrapper struct {
	l *list.List
}

func NewListWrapper() *ListWrapper {
	return &ListWrapper{l: list.New()}
}

func (lw *ListWrapper) Len() int {
	return lw.l.Len()
}

func (lw *ListWrapper) PushFront(val []byte) {
	lw.l.PushFront(val)
}

func (lw *ListWrapper) PushBack(val []byte) {
	lw.l.PushBack(val)
}

func (lw *ListWrapper) PopFront() ([]byte, bool) {
	if lw.l.Len() == 0 {
		return nil, false
	}
	elem := lw.l.Front()
	lw.l.Remove(elem)
	return elem.Value.([]byte), true
}

func (lw *ListWrapper) PopBack() ([]byte, bool) {
	if lw.l.Len() == 0 {
		return nil, false
	}
	elem := lw.l.Back()
	lw.l.Remove(elem)
	return elem.Value.([]byte), true
}

func (lw *ListWrapper) Clone() *ListWrapper {
	nl := NewListWrapper()
	for e := lw.l.Front(); e != nil; e = e.Next() {
		val := e.Value.([]byte)
		copied := make([]byte, len(val))
		copy(copied, val)
		nl.PushBack(copied)
	}
	return nl
}

// RegisterListCommands registers all List operations in the registry.
func RegisterListCommands(registry *command.Registry) {
	registry.Register(&command.Command{
		Name:     "LPUSH",
		Handler:  handleLPush,
		Arity:    -3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "RPUSH",
		Handler:  handleRPush,
		Arity:    -3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "LPOP",
		Handler:  handleLPop,
		Arity:    -2,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "RPOP",
		Handler:  handleRPop,
		Arity:    -2,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "LRANGE",
		Handler:  handleLRange,
		Arity:    4,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "LLEN",
		Handler:  handleLLen,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "LINDEX",
		Handler:  handleLIndex,
		Arity:    3,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "LREM",
		Handler:  handleLRem,
		Arity:    4,
		Flags:    []string{"write"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "LTRIM",
		Handler:  handleLTrim,
		Arity:    4,
		Flags:    []string{"write"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "BLPOP",
		Handler:  handleBLPop,
		Arity:    -3,
		Flags:    []string{"write"},
		FirstKey: 1, LastKey: -2, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "BRPOP",
		Handler:  handleBRPop,
		Arity:    -3,
		Flags:    []string{"write"},
		FirstKey: 1, LastKey: -2, Step: 1,
	})
}

func handleLPush(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		var lw *ListWrapper
		if exists {
			if obj.Type != storage.TypeList {
				return resp.NewError(errors.ErrWrongType)
			}
			lw = obj.Value.(*ListWrapper)
		} else {
			lw = NewListWrapper()
			s.SetObject(db, key, &storage.Object{Type: storage.TypeList, Value: lw})
		}

		// Push each argument
		var newLen int64
		for i := 1; i < len(args); i++ {
			val := args[i].ToBytes()
			// Try to notify waiters first!
			if s.CheckAndNotifyWaiter(db, key, val) {
				continue
			}
			lw.PushFront(val)
		}
		newLen = int64(lw.Len())

		// If list became empty because all items notified waiters, delete key
		if newLen == 0 {
			s.DeleteObject(db, key)
		}

		return resp.NewInteger(newLen)
	})
}

func handleRPush(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		var lw *ListWrapper
		if exists {
			if obj.Type != storage.TypeList {
				return resp.NewError(errors.ErrWrongType)
			}
			lw = obj.Value.(*ListWrapper)
		} else {
			lw = NewListWrapper()
			s.SetObject(db, key, &storage.Object{Type: storage.TypeList, Value: lw})
		}

		var newLen int64
		for i := 1; i < len(args); i++ {
			val := args[i].ToBytes()
			// Try to notify waiters first!
			if s.CheckAndNotifyWaiter(db, key, val) {
				continue
			}
			lw.PushBack(val)
		}
		newLen = int64(lw.Len())

		if newLen == 0 {
			s.DeleteObject(db, key)
		}

		return resp.NewInteger(newLen)
	})
}

func handleLPop(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewNull()
		}
		if obj.Type != storage.TypeList {
			return resp.NewError(errors.ErrWrongType)
		}
		lw := obj.Value.(*ListWrapper)
		val, popped := lw.PopFront()
		if !popped {
			return resp.NewNull()
		}

		if lw.Len() == 0 {
			s.DeleteObject(db, key)
		}

		return resp.NewBulkString(val)
	})
}

func handleRPop(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewNull()
		}
		if obj.Type != storage.TypeList {
			return resp.NewError(errors.ErrWrongType)
		}
		lw := obj.Value.(*ListWrapper)
		val, popped := lw.PopBack()
		if !popped {
			return resp.NewNull()
		}

		if lw.Len() == 0 {
			s.DeleteObject(db, key)
		}

		return resp.NewBulkString(val)
	})
}

func handleLRange(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	start, err1 := strconv.ParseInt(args[1].ToString(), 10, 64)
	stop, err2 := strconv.ParseInt(args[2].ToString(), 10, 64)
	if err1 != nil || err2 != nil {
		return resp.NewError(errors.ErrNotInteger)
	}

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewArray([]resp.Value{})
		}
		if obj.Type != storage.TypeList {
			return resp.NewError(errors.ErrWrongType)
		}
		lw := obj.Value.(*ListWrapper)
		length := int64(lw.Len())

		// Normalize negative indices
		if start < 0 {
			start = length + start
		}
		if start < 0 {
			start = 0
		}
		if stop < 0 {
			stop = length + stop
		}
		if stop >= length {
			stop = length - 1
		}

		if start > stop || start >= length {
			return resp.NewArray([]resp.Value{})
		}

		result := make([]resp.Value, 0, stop-start+1)
		idx := int64(0)
		for e := lw.l.Front(); e != nil; e = e.Next() {
			if idx >= start && idx <= stop {
				result = append(result, resp.NewBulkString(e.Value.([]byte)))
			}
			idx++
			if idx > stop {
				break
			}
		}
		return resp.NewArray(result)
	})
}

func handleLLen(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeList {
			return resp.NewError(errors.ErrWrongType)
		}
		return resp.NewInteger(int64(obj.Value.(*ListWrapper).Len()))
	})
}

func handleLIndex(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()
	idx, err := strconv.ParseInt(args[1].ToString(), 10, 64)
	if err != nil {
		return resp.NewError(errors.ErrNotInteger)
	}

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewNull()
		}
		if obj.Type != storage.TypeList {
			return resp.NewError(errors.ErrWrongType)
		}
		lw := obj.Value.(*ListWrapper)
		length := int64(lw.Len())

		if idx < 0 {
			idx = length + idx
		}

		if idx < 0 || idx >= length {
			return resp.NewNull()
		}

		curr := int64(0)
		for e := lw.l.Front(); e != nil; e = e.Next() {
			if curr == idx {
				return resp.NewBulkString(e.Value.([]byte))
			}
			curr++
		}
		return resp.NewNull()
	})
}

func handleLRem(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()
	count, err1 := strconv.ParseInt(args[1].ToString(), 10, 64)
	val := args[2].ToBytes()
	if err1 != nil {
		return resp.NewError(errors.ErrNotInteger)
	}

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeList {
			return resp.NewError(errors.ErrWrongType)
		}
		lw := obj.Value.(*ListWrapper)

		removed := int64(0)
		if count > 0 {
			// Remove from head to tail
			e := lw.l.Front()
			for e != nil {
				next := e.Next()
				if string(e.Value.([]byte)) == string(val) {
					lw.l.Remove(e)
					removed++
					if removed == count {
						break
					}
				}
				e = next
			}
		} else if count < 0 {
			// Remove from tail to head
			limit := -count
			e := lw.l.Back()
			for e != nil {
				prev := e.Prev()
				if string(e.Value.([]byte)) == string(val) {
					lw.l.Remove(e)
					removed++
					if removed == limit {
						break
					}
				}
				e = prev
			}
		} else {
			// Remove all
			e := lw.l.Front()
			for e != nil {
				next := e.Next()
				if string(e.Value.([]byte)) == string(val) {
					lw.l.Remove(e)
					removed++
				}
				e = next
			}
		}

		if lw.Len() == 0 {
			s.DeleteObject(db, key)
		}

		return resp.NewInteger(removed)
	})
}

func handleLTrim(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()
	start, err1 := strconv.ParseInt(args[1].ToString(), 10, 64)
	stop, err2 := strconv.ParseInt(args[2].ToString(), 10, 64)
	if err1 != nil || err2 != nil {
		return resp.NewError(errors.ErrNotInteger)
	}

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewSimpleString("OK")
		}
		if obj.Type != storage.TypeList {
			return resp.NewError(errors.ErrWrongType)
		}
		lw := obj.Value.(*ListWrapper)
		length := int64(lw.Len())

		if start < 0 {
			start = length + start
		}
		if start < 0 {
			start = 0
		}
		if stop < 0 {
			stop = length + stop
		}
		if stop >= length {
			stop = length - 1
		}

		if start > stop || start >= length {
			s.DeleteObject(db, key)
			return resp.NewSimpleString("OK")
		}

		curr := int64(0)
		e := lw.l.Front()
		for e != nil {
			next := e.Next()
			if curr < start || curr > stop {
				lw.l.Remove(e)
			}
			curr++
			e = next
		}

		if lw.Len() == 0 {
			s.DeleteObject(db, key)
		}

		return resp.NewSimpleString("OK")
	})
}

// handleBLPop and handleBRPop share the blocking execution logic.
func handleBLPop(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	return handleBlockingPop(ctx, session, store, args, true)
}

func handleBRPop(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	return handleBlockingPop(ctx, session, store, args, false)
}

// handleBlockingPop implements the core logic for BLPOP and BRPOP.
// Concurrency Pattern: Deferred Execution Wait-Queue.
// 1. Shard-Boundary Validation: Validates that all target keys hash to the same storage shard index.
//    This prevents cross-shard coordinate locking issues.
// 2. Immediate Check: Performs a non-blocking scan on the shard database map. If an element
//    is already present on any of the target lists, it pops it immediately and returns.
// 3. Blocking Waiter Registration: If all target lists are empty, it generates a response channel,
//    combines it with the client context (with timeout), and registers this Waiter struct on the shard.
// 4. Thread-Safe Pipe: The execution goroutine yields, waiting on either the response channel
//    or a context timeout. If another client pushes to the list, the shard delivers the value
//    directly to the blocked client's channel, ensuring zero database overhead.
func handleBlockingPop(ctx context.Context, session command.Session, store command.Storage, args []resp.Value, isLeft bool) resp.Value {
	db := session.GetDB()
	numKeys := len(args) - 1
	keys := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = args[i].ToString()
	}

	timeoutSec, err := strconv.ParseFloat(args[len(args)-1].ToString(), 64)
	if err != nil || timeoutSec < 0 {
		return resp.NewError(errors.ErrNotInteger)
	}

	// 1. Verify all keys belong to the same shard to avoid cross-shard locking issues.
	shardIdx := store.GetShardIndex(keys[0])
	for _, k := range keys[1:] {
		if store.GetShardIndex(k) != shardIdx {
			return resp.NewError(errors.ErrCrossSlot)
		}
	}

	// 2. Perform immediate non-blocking check on the shard
	var immediateVal resp.Value
	immediateFound := false

	store.ExecOnShardIndex(ctx, shardIdx, func(s *shard.Shard) resp.Value {
		for _, k := range keys {
			obj, exists := s.GetObject(db, k)
			if exists {
				if obj.Type != storage.TypeList {
					immediateVal = resp.NewError(errors.ErrWrongType)
					immediateFound = true
					return resp.Value{}
				}
				lw := obj.Value.(*ListWrapper)
				var val []byte
				var popped bool
				if isLeft {
					val, popped = lw.PopFront()
				} else {
					val, popped = lw.PopBack()
				}

				if popped {
					if lw.Len() == 0 {
						s.DeleteObject(db, k)
					}
					immediateVal = resp.NewArray([]resp.Value{resp.NewString(k), resp.NewBulkString(val)})
					immediateFound = true
					return resp.Value{}
				}
			}
		}
		return resp.Value{}
	})

	if immediateFound {
		return immediateVal
	}

	// 3. If no elements found immediately, block client
	respChan := make(chan storage.WaitResult, 1)
	waitCtx := ctx
	var cancel context.CancelFunc
	if timeoutSec > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, time.Duration(timeoutSec*float64(time.Second)))
		defer cancel()
	}

	waiter := storage.Waiter{
		RespChan: respChan,
		Ctx:      waitCtx,
	}

	// Register waiter on shard
	store.ExecOnShardIndex(ctx, shardIdx, func(s *shard.Shard) resp.Value {
		for _, k := range keys {
			s.AddWaiter(db, k, waiter)
		}
		return resp.Value{}
	})

	// Wait for delivery or timeout
	select {
	case res := <-respChan:
		return resp.NewArray([]resp.Value{resp.NewString(res.Key), resp.NewBulkString(res.Value)})
	case <-waitCtx.Done():
		return resp.NewNull()
	}
}
