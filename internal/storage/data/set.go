package data

import (
	"context"
	"math/rand"
	"strconv"
	"time"

	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage"
	"redis-go/internal/storage/shard"
	"redis-go/pkg/errors"
)

// SetWrapper wraps a Go map representing a Set, and supports cloning.
type SetWrapper struct {
	m map[string]struct{}
}

func NewSetWrapper() *SetWrapper {
	return &SetWrapper{m: make(map[string]struct{})}
}

func (sw *SetWrapper) Len() int {
	return len(sw.m)
}

func (sw *SetWrapper) Add(member string) bool {
	if _, exists := sw.m[member]; exists {
		return false
	}
	sw.m[member] = struct{}{}
	return true
}

func (sw *SetWrapper) Remove(member string) bool {
	if _, exists := sw.m[member]; !exists {
		return false
	}
	delete(sw.m, member)
	return true
}

func (sw *SetWrapper) Contains(member string) bool {
	_, exists := sw.m[member]
	return exists
}

func (sw *SetWrapper) Members() []string {
	members := make([]string, 0, len(sw.m))
	for k := range sw.m {
		members = append(members, k)
	}
	return members
}

func (sw *SetWrapper) Clone() *SetWrapper {
	nsw := NewSetWrapper()
	for k := range sw.m {
		nsw.m[k] = struct{}{}
	}
	return nsw
}

// RegisterSetCommands registers Set operations in the registry.
func RegisterSetCommands(registry *command.Registry) {
	registry.Register(&command.Command{
		Name:     "SADD",
		Handler:  handleSAdd,
		Arity:    -3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SREM",
		Handler:  handleSRem,
		Arity:    -3,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SISMEMBER",
		Handler:  handleSIsMember,
		Arity:    3,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SMEMBERS",
		Handler:  handleSMembers,
		Arity:    2,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SCARD",
		Handler:  handleSCard,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SUNION",
		Handler:  handleSUnion,
		Arity:    -2,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: -1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SINTER",
		Handler:  handleSInter,
		Arity:    -2,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: -1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SDIFF",
		Handler:  handleSDiff,
		Arity:    -2,
		Flags:    []string{"readonly"},
		FirstKey: 1, LastKey: -1, Step: 1,
	})
	registry.Register(&command.Command{
		Name:     "SPOP",
		Handler:  handleSPop,
		Arity:    -2,
		Flags:    []string{"write", "fast"},
		FirstKey: 1, LastKey: 1, Step: 1,
	})
}

func handleSAdd(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		var sw *SetWrapper
		if exists {
			if obj.Type != storage.TypeSet {
				return resp.NewError(errors.ErrWrongType)
			}
			sw = obj.Value.(*SetWrapper)
		} else {
			sw = NewSetWrapper()
			s.SetObject(db, key, &storage.Object{Type: storage.TypeSet, Value: sw})
		}

		added := 0
		for i := 1; i < len(args); i++ {
			if sw.Add(args[i].ToString()) {
				added++
			}
		}
		return resp.NewInteger(int64(added))
	})
}

func handleSRem(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeSet {
			return resp.NewError(errors.ErrWrongType)
		}
		sw := obj.Value.(*SetWrapper)

		removed := 0
		for i := 1; i < len(args); i++ {
			if sw.Remove(args[i].ToString()) {
				removed++
			}
		}

		if sw.Len() == 0 {
			s.DeleteObject(db, key)
		}
		return resp.NewInteger(int64(removed))
	})
}

func handleSIsMember(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	member := args[1].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeSet {
			return resp.NewError(errors.ErrWrongType)
		}
		sw := obj.Value.(*SetWrapper)
		if sw.Contains(member) {
			return resp.NewInteger(1)
		}
		return resp.NewInteger(0)
	})
}

func handleSMembers(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewArray([]resp.Value{})
		}
		if obj.Type != storage.TypeSet {
			return resp.NewError(errors.ErrWrongType)
		}
		sw := obj.Value.(*SetWrapper)
		members := sw.Members()

		result := make([]resp.Value, len(members))
		for i, m := range members {
			result[i] = resp.NewString(m)
		}
		return resp.NewArray(result)
	})
}

func handleSCard(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			return resp.NewInteger(0)
		}
		if obj.Type != storage.TypeSet {
			return resp.NewError(errors.ErrWrongType)
		}
		return resp.NewInteger(int64(obj.Value.(*SetWrapper).Len()))
	})
}

func handleSUnion(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	db := session.GetDB()
	unionMap := make(map[string]struct{})

	for _, arg := range args {
		key := arg.ToString()
		res := store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
			obj, exists := s.GetObject(db, key)
			if !exists {
				return resp.Value{}
			}
			if obj.Type != storage.TypeSet {
				return resp.NewError(errors.ErrWrongType)
			}
			sw := obj.Value.(*SetWrapper)
			members := sw.Members()

			result := make([]resp.Value, len(members))
			for i, m := range members {
				result[i] = resp.NewString(m)
			}
			return resp.NewArray(result)
		})

		if res.Type == resp.TypeError {
			return res
		}

		for _, m := range res.Array {
			unionMap[m.ToString()] = struct{}{}
		}
	}

	result := make([]resp.Value, 0, len(unionMap))
	for k := range unionMap {
		result = append(result, resp.NewString(k))
	}
	return resp.NewArray(result)
}

func handleSInter(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	db := session.GetDB()
	var interMap map[string]struct{}

	for idx, arg := range args {
		key := arg.ToString()
		res := store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
			obj, exists := s.GetObject(db, key)
			if !exists {
				return resp.Value{}
			}
			if obj.Type != storage.TypeSet {
				return resp.NewError(errors.ErrWrongType)
			}
			sw := obj.Value.(*SetWrapper)
			members := sw.Members()

			result := make([]resp.Value, len(members))
			for i, m := range members {
				result[i] = resp.NewString(m)
			}
			return resp.NewArray(result)
		})

		if res.Type == resp.TypeError {
			return res
		}

		if res.Null || len(res.Array) == 0 {
			return resp.NewArray([]resp.Value{})
		}

		if idx == 0 {
			interMap = make(map[string]struct{})
			for _, m := range res.Array {
				interMap[m.ToString()] = struct{}{}
			}
		} else {
			currentMap := make(map[string]struct{})
			for _, m := range res.Array {
				currentMap[m.ToString()] = struct{}{}
			}

			for k := range interMap {
				if _, exists := currentMap[k]; !exists {
					delete(interMap, k)
				}
			}
			if len(interMap) == 0 {
				return resp.NewArray([]resp.Value{})
			}
		}
	}

	result := make([]resp.Value, 0, len(interMap))
	for k := range interMap {
		result = append(result, resp.NewString(k))
	}
	return resp.NewArray(result)
}

func handleSDiff(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	db := session.GetDB()
	diffMap := make(map[string]struct{})

	// Load first set
	firstKey := args[0].ToString()
	res := store.ExecOnShard(ctx, firstKey, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, firstKey)
		if !exists {
			return resp.Value{}
		}
		if obj.Type != storage.TypeSet {
			return resp.NewError(errors.ErrWrongType)
		}
		sw := obj.Value.(*SetWrapper)
		members := sw.Members()

		result := make([]resp.Value, len(members))
		for i, m := range members {
			result[i] = resp.NewString(m)
		}
		return resp.NewArray(result)
	})

	if res.Type == resp.TypeError {
		return res
	}

	for _, m := range res.Array {
		diffMap[m.ToString()] = struct{}{}
	}

	// Subtract subsequent sets
	for _, arg := range args[1:] {
		key := arg.ToString()
		res := store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
			obj, exists := s.GetObject(db, key)
			if !exists {
				return resp.Value{}
			}
			if obj.Type != storage.TypeSet {
				return resp.NewError(errors.ErrWrongType)
			}
			sw := obj.Value.(*SetWrapper)
			members := sw.Members()

			result := make([]resp.Value, len(members))
			for i, m := range members {
				result[i] = resp.NewString(m)
			}
			return resp.NewArray(result)
		})

		if res.Type == resp.TypeError {
			return res
		}

		for _, m := range res.Array {
			delete(diffMap, m.ToString())
		}
		if len(diffMap) == 0 {
			return resp.NewArray([]resp.Value{})
		}
	}

	result := make([]resp.Value, 0, len(diffMap))
	for k := range diffMap {
		result = append(result, resp.NewString(k))
	}
	return resp.NewArray(result)
}

func handleSPop(ctx context.Context, session command.Session, store command.Storage, args []resp.Value) resp.Value {
	key := args[0].ToString()
	db := session.GetDB()

	count := 1
	hasCount := false
	if len(args) > 1 {
		c, err := strconv.Atoi(args[1].ToString())
		if err != nil || c < 0 {
			return resp.NewError(errors.ErrNotInteger)
		}
		count = c
		hasCount = true
	}

	return store.ExecOnShard(ctx, key, func(s *shard.Shard) resp.Value {
		obj, exists := s.GetObject(db, key)
		if !exists {
			if hasCount {
				return resp.NewArray([]resp.Value{})
			}
			return resp.NewNull()
		}
		if obj.Type != storage.TypeSet {
			return resp.NewError(errors.ErrWrongType)
		}
		sw := obj.Value.(*SetWrapper)

		members := sw.Members()
		if len(members) == 0 {
			if hasCount {
				return resp.NewArray([]resp.Value{})
			}
			return resp.NewNull()
		}

		if count > len(members) {
			count = len(members)
		}

		// Pick random members to pop
		rand.Seed(time.Now().UnixNano())
		popped := make([]resp.Value, count)
		for i := 0; i < count; i++ {
			idx := rand.Intn(len(members))
			member := members[idx]

			// Remove from slice
			members[idx] = members[len(members)-1]
			members = members[:len(members)-1]

			// Remove from set
			sw.Remove(member)
			popped[i] = resp.NewString(member)
		}

		if sw.Len() == 0 {
			s.DeleteObject(db, key)
		}

		if hasCount {
			return resp.NewArray(popped)
		}
		return popped[0]
	})
}
