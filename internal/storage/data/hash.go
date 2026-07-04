package data

import (
	"context"
	"strconv"

	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage"
	"redis-go/internal/storage/shard"
	"redis-go/pkg/errors"
)

// HashWrapper wraps a Go map representing a Hash and supports cloning.
type HashWrapper struct {
	m map[string][]byte
}

func NewHashWrapper() *HashWrapper {
	return &HashWrapper{m: make(map[string][]byte)}
}

func (hw *HashWrapper) Len() int {
	return len(hw.m)
}

func (hw *HashWrapper) Set(field string, val []byte) bool {
	_, exists := hw.m[field]
	buf := make([]byte, len(val))
	copy(buf, val)
	hw.m[field] = buf
	return !exists // Returns true if field is new
}

func (hw *HashWrapper) Get(field string) ([]byte, bool) {
	val, exists := hw.m[field]
	return val, exists
}

func (hw *HashWrapper) Delete(field string) bool {
	if _, exists := hw.m[field]; !exists {
		return false
	}
	delete(hw.m, field)
	return true
}

func (hw *HashWrapper) Exists(field string) bool {
	_, exists := hw.m[field]
	return exists
}

func (hw *HashWrapper) Keys() []string {
	keys := make([]string, 0, len(hw.m))
	for k := range hw.m {
		keys = append(keys, k)
	}
	return keys
}

func (hw *HashWrapper) Values() [][]byte {
	vals := make([][]byte, 0, len(hw.m))
	for _, v := range hw.m {
		vals = append(vals, v)
	}
	return vals
}

func (hw *HashWrapper) GetAll() []resp.Value {
	result := make([]resp.Value, 0, len(hw.m)*2)
	for k, v := range hw.m {
		result = append(result, resp.NewString(k), resp.NewBulkString(v))
	}
	return result
}

func (hw *HashWrapper) Clone() *HashWrapper {
	nhw := NewHashWrapper()
	for k, v := range hw.m {
		buf := make([]byte, len(v))
		copy(buf, v)
		nhw.m[k] = buf
	}
	return nhw
}

// RegisterHashCommands registers all Hash operations in the registry.
func RegisterHashCommands(registry *command.Registry) {
	registry.Register(&command.Command{
		Name:     "HSET",
		Handler:  handleHSet,
		Arity:    -4,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HGET",
		Handler:  handleHGet,
		Arity:    3,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HGETALL",
		Handler:  handleHGetAll,
		Arity:    2,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HDEL",
		Handler:  handleHDel,
		Arity:    -3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HLEN",
		Handler:  handleHLen,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HEXISTS",
		Handler:  handleHExists,
		Arity:    3,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HKEYS",
		Handler:  handleHKeys,
		Arity:    2,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HVALS",
		Handler:  handleHVals,
		Arity:    2,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HINCRBY",
		Handler:  handleHIncrBy,
		Arity:    4,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HMSET",
		Handler:  handleHSet, // HMSET is identical to HSET in behavior
		Arity:    -4,
		Flags:    []string{"write"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "HMGET",
		Handler:  handleHMGet,
		Arity:    -3,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
}

func handleHSet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	if len(args)%2 != 1 {
		return resp.NewError(errors.WrongArgCountErr("hset"))
	}
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		var hw *HashWrapper
		if exists {
			if obj.Type != storage.TypeHash {
				return resp.NewError(errors.ErrWrongType)
			}
			hw = obj.Value.(*HashWrapper)
		} else {
			hw = NewHashWrapper()
			s.SetObject(db, key, &storage.Object{Type: storage.TypeHash, Value: hw})
		}

		created := 0
		for i := 1; i < len(args); i += 2 {
			f := args[i].ToString()
			v := args[i+1].ToBytes()
			if hw.Set(f, v) {
				created++
			}
		}
		return resp.NewInteger(int64(created))
	})
}

func handleHGet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	field := args[1].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewNull()
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		hw := obj.Value.(*HashWrapper)
		val, found := hw.Get(field)
		if !found {
			return resp.NewNull()
		}
		return resp.NewBulkString(val)
	})
}

func handleHGetAll(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewArray([]resp.Value{})
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		hw := obj.Value.(*HashWrapper)
		return resp.NewArray(hw.GetAll())
	})
}

func handleHDel(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		hw := obj.Value.(*HashWrapper)

		deleted := 0
		for i := 1; i < len(args); i++ {
			if hw.Delete(args[i].ToString()) {
				deleted++
			}
		}

		if hw.Len() == 0 {
			s.DeleteObject(db, key)
		}
		return resp.NewInteger(int64(deleted))
	})
}

func handleHLen(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		return resp.NewInteger(int64(obj.Value.(*HashWrapper).Len()))
	})
}

func handleHExists(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	field := args[1].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		hw := obj.Value.(*HashWrapper)
		if hw.Exists(field) {
			return resp.NewInteger(1)
		}
		return resp.NewInteger(0)
	})
}

func handleHKeys(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewArray([]resp.Value{})
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		hw := obj.Value.(*HashWrapper)
		fields := hw.Keys()

		result := make([]resp.Value, len(fields))
		for i, f := range fields {
			result[i] = resp.NewString(f)
		}
		return resp.NewArray(result)
	})
}

func handleHVals(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewArray([]resp.Value{})
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		hw := obj.Value.(*HashWrapper)
		vals := hw.Values()

		result := make([]resp.Value, len(vals))
		for i, v := range vals {
			result[i] = resp.NewBulkString(v)
		}
		return resp.NewArray(result)
	})
}

func handleHIncrBy(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	field := args[1].ToString()
	increment, err := strconv.ParseInt(args[2].ToString(), 10, 64)
	if err != nil {
		return resp.NewError(errors.ErrNotInteger)
	}
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		var hw *HashWrapper
		if exists {
			if obj.Type != storage.TypeHash {
				return resp.NewError(errors.ErrWrongType)
			}
			hw = obj.Value.(*HashWrapper)
		} else {
			hw = NewHashWrapper()
			s.SetObject(db, key, &storage.Object{Type: storage.TypeHash, Value: hw})
		}

		var current int64
		valBytes, found := hw.Get(field)
		if found {
			var err error
			current, err = strconv.ParseInt(string(valBytes), 10, 64)
			if err != nil {
				return resp.NewError(errors.ErrNotInteger)
			}
		}

		current += increment
		newValBytes := []byte(strconv.FormatInt(current, 10))
		hw.Set(field, newValBytes)
		return resp.NewInteger(current)
	})
}

func handleHMGet(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			result := make([]resp.Value, len(args)-1)
			for i := range result {
				result[i] = resp.NewNull()
			}
			return resp.NewArray(result)
		}
		if obj.Type != storage.TypeHash {
			return resp.NewError(errors.ErrWrongType)
		}
		hw := obj.Value.(*HashWrapper)

		result := make([]resp.Value, len(args)-1)
		for i := 1; i < len(args); i++ {
			field := args[i].ToString()
			val, found := hw.Get(field)
			if !found {
				result[i-1] = resp.NewNull()
			} else {
				result[i-1] = resp.NewBulkString(val)
			}
		}
		return resp.NewArray(result)
	})
}
