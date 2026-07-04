package data

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage"
	"redis-go/internal/storage/shard"
	"redis-go/pkg/errors"
)

// RegisterStringCommands registers all string and key management commands into the registry.
func RegisterStringCommands(registry *command.Registry) {
	registry.Register(&command.Command{
		Name:     "GET",
		Handler:  handleGet,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SET",
		Handler:  handleSet,
		Arity:    -3,
		Flags:    []string{"write"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "GETSET",
		Handler:  handleGetSet,
		Arity:    3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "APPEND",
		Handler:  handleAppend,
		Arity:    3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "STRLEN",
		Handler:  handleStrLen,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "INCR",
		Handler:  handleIncr,
		Arity:    2,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "DECR",
		Handler:  handleDecr,
		Arity:    2,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "INCRBY",
		Handler:  handleIncrBy,
		Arity:    3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "DECRBY",
		Handler:  handleDecrBy,
		Arity:    3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "MGET",
		Handler:  handleMGet,
		Arity:    -2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: -1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "MSET",
		Handler:  handleMSet,
		Arity:    -3,
		Flags:    []string{"write"},
		FirstKey: 1, LastKey: -1, Step: 2,
	})
	registry.Register(&command.Command{
		Name:     "DEL",
		Handler:  handleDel,
		Arity:    -2,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: -1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "EXISTS",
		Handler:  handleExists,
		Arity:    -2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: -1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "TYPE",
		Handler:  handleType,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "KEYS",
		Handler:  handleKeys,
		Arity:    2,
		Flags:    []string{"readonly"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
}

// handleGet retrieves the value of a string key.
// SOLID Design: Implements SRP (Single Responsibility) for key retrieval.
// Concurrency Pattern: Execution Closure Delegation.
// We pass an anonymous execution function (`func(s *shard.Shard)`) to the shard manager.
// The manager routes this closure to the correct shard actor channel, ensuring
// the query runs sequentially inside the shard goroutine, maintaining thread safety.
func handleGet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()
	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewNull()
		}
		if obj.Type != storage.TypeString {
			return resp.NewError(errors.ErrWrongType)
		}
		return resp.NewBulkString(obj.Value.([]byte))
	})
}

func handleSet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	val := args[1].ToBytes()
	db := session.GetDB()

	var ttl time.Duration
	nx := false
	xx := false

	// Parse optional arguments: EX seconds, PX milliseconds, NX, XX
	for i := 2; i < len(args); i++ {
		arg := strings.ToUpper(args[i].ToString())
		switch arg {
		case "EX":
			if i+1 >= len(args) {
				return resp.NewError(errors.SyntaxErr("EX option requires an argument"))
			}
			sec, err := strconv.ParseInt(args[i+1].ToString(), 10, 64)
			if err != nil || sec <= 0 {
				return resp.NewError(errors.ErrNotInteger)
			}
			ttl = time.Duration(sec) * time.Second
			i++
		case "PX":
			if i+1 >= len(args) {
				return resp.NewError(errors.SyntaxErr("PX option requires an argument"))
			}
			ms, err := strconv.ParseInt(args[i+1].ToString(), 10, 64)
			if err != nil || ms <= 0 {
				return resp.NewError(errors.ErrNotInteger)
			}
			ttl = time.Duration(ms) * time.Millisecond
			i++
		case "NX":
			nx = true
		case "XX":
			xx = true
		default:
			return resp.NewError(errors.SyntaxErr("unsupported option"))
		}
	}

	if nx && xx {
		return resp.NewError(errors.SyntaxErr("XX and NX options at the same time are not compatible"))
	}

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		_, exists := s.GetObject(db, key)
		if nx && exists {
			return resp.NewNull()
		}
		if xx && !exists {
			return resp.NewNull()
		}

		var expiresAt time.Time
		if ttl > 0 {
			expiresAt = time.Now().Add(ttl)
		}

		buf := make([]byte, len(val))
		copy(buf, val)

		s.SetObject(db, key, &storage.Object{
			Type:      storage.TypeString,
			Value:     buf,
			ExpiresAt: expiresAt,
		})
		return resp.NewSimpleString("OK")
	})
}

func handleGetSet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	val := args[1].ToBytes()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		oldObj, exists := s.GetObject(db, key)
		var oldVal resp.Value
		if !exists {
			oldVal = resp.NewNull()
		} else if oldObj.Type != storage.TypeString {
			return resp.NewError(errors.ErrWrongType)
		} else {
			oldVal = resp.NewBulkString(oldObj.Value.([]byte))
		}

		buf := make([]byte, len(val))
		copy(buf, val)
		s.SetObject(db, key, &storage.Object{
			Type:  storage.TypeString,
			Value: buf,
		})
		return oldVal
	})
}

func handleAppend(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	val := args[1].ToBytes()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if exists && obj.Type != storage.TypeString {
			return resp.NewError(errors.ErrWrongType)
		}

		var newBuf []byte
		if exists {
			oldBuf := obj.Value.([]byte)
			newBuf = make([]byte, len(oldBuf)+len(val))
			copy(newBuf, oldBuf)
			copy(newBuf[len(oldBuf):], val)
		} else {
			newBuf = make([]byte, len(val))
			copy(newBuf, val)
		}

		s.SetObject(db, key, &storage.Object{
			Type:  storage.TypeString,
			Value: newBuf,
		})
		return resp.NewInteger(int64(len(newBuf)))
	})
}

func handleStrLen(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeString {
			return resp.NewError(errors.ErrWrongType)
		}
		return resp.NewInteger(int64(len(obj.Value.([]byte))))
	})
}

func handleIncr(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	return incrDecrBy(ctx, session, store, args[0].ToString(), 1)
}

func handleDecr(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	return incrDecrBy(ctx, session, store, args[0].ToString(), -1)
}

func handleIncrBy(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	delta, err := strconv.ParseInt(args[1].ToString(), 10, 64)
	if err != nil {
		return resp.NewError(errors.ErrNotInteger)
	}
	return incrDecrBy(ctx, session, store, args[0].ToString(), delta)
}

func handleDecrBy(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	delta, err := strconv.ParseInt(args[1].ToString(), 10, 64)
	if err != nil {
		return resp.NewError(errors.ErrNotInteger)
	}
	return incrDecrBy(ctx, session, store, args[0].ToString(), -delta)
}

func incrDecrBy(ctx context.Context, session command.Session, store command.Storage, key string, delta int64) resp.Value {
	db := session.GetDB()
	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		var current int64
		if exists {
			if obj.Type != storage.TypeString {
				return resp.NewError(errors.ErrWrongType)
			}
			valStr := string(obj.Value.([]byte))
			var err error
			current, err = strconv.ParseInt(valStr, 10, 64)
			if err != nil {
				return resp.NewError(errors.ErrNotInteger)
			}
		}

		current += delta
		newValStr := strconv.FormatInt(current, 10)
		s.SetObject(db, key, &storage.Object{
			Type:  storage.TypeString,
			Value: []byte(newValStr),
		})
		return resp.NewInteger(current)
	})
}

func handleMGet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	db := session.GetDB()
	results := make([]resp.Value, len(args))

	for i, arg := range args {
		key := arg.ToString()
		results[i] = store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
			obj, exists := s.GetObject(db, key)
			if !exists || obj.Type != storage.TypeString {
				return resp.NewNull()
			}
			return resp.NewBulkString(obj.Value.([]byte))
		})
	}
	return resp.NewArray(results)
}

func handleMSet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	if len(args)%2 != 0 {
		return resp.NewError(errors.WrongArgCountErr("mset"))
	}
	db := session.GetDB()

	for i := 0; i < len(args); i += 2 {
		key := args[i].ToString()
		val := args[i+1].ToBytes()
		store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
			buf := make([]byte, len(val))
			copy(buf, val)
			s.SetObject(db, key, &storage.Object{
				Type:  storage.TypeString,
				Value: buf,
			})
			return resp.NewSimpleString("OK")
		})
	}
	return resp.NewSimpleString("OK")
}

func handleDel(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	db := session.GetDB()
	var count int64
	for _, arg := range args {
		key := arg.ToString()
		res := store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
			if s.DeleteObject(db, key) {
				return resp.NewInteger(1)
			}
			return resp.NewInteger(0)
		})
		count += res.Integer
	}
	return resp.NewInteger(count)
}

func handleExists(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	db := session.GetDB()
	var count int64
	for _, arg := range args {
		key := arg.ToString()
		res := store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
			if _, exists := s.GetObject(db, key); exists {
				return resp.NewInteger(1)
			}
			return resp.NewInteger(0)
		})
		count += res.Integer
	}
	return resp.NewInteger(count)
}

func handleType(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()
	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewSimpleString("none")
		}
		return resp.NewSimpleString(string(obj.Type))
	})
}

func handleKeys(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	pattern := args[0].ToString()
	db := session.GetDB()

	shardResults := store.ExecOnAllShards(ctx, func(s *shard.Shard) resp.Value {
		dbMap := s.GetDBMap(db)
		var matched []resp.Value
		now := time.Now()
		for k, v := range dbMap {
			if v.IsExpired(now) {
				delete(dbMap, k)
				continue
			}
			if matchPattern(pattern, k) {
				matched = append(matched, resp.NewString(k))
			}
		}
		return resp.NewArray(matched)
	})

	allKeys := make([]resp.Value, 0)
	for _, res := range shardResults {
		if res.Type == resp.TypeArray {
			allKeys = append(allKeys, res.Array...)
		}
	}
	return resp.NewArray(allKeys)
}

// matchPattern performs simple glob-like pattern matching for KEYS command.
func matchPattern(pattern, str string) bool {
	if pattern == "*" {
		return true
	}
	matched, err := filepath.Match(pattern, str)
	if err != nil {
		return pattern == str
	}
	return matched
}
