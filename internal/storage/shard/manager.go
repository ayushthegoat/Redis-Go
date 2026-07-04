package shard

import (
	"context"
	"hash/fnv"
	"sync"

	"redis-go/internal/protocol/resp"
	"redis-go/pkg/errors"
)

const (
	DefaultShardCount = 16
	DefaultChanSize   = 1024
)

// Manager routes commands across 16 storage shards using FNV-1a key hashing.
type Manager struct {
	shards    []*Shard
	numShards int
	reqPool   sync.Pool
	respPool  sync.Pool
}

// NewManager creates a new sharded storage manager.
func NewManager(numShards int) *Manager {
	if numShards <= 0 {
		numShards = DefaultShardCount
	}
	m := &Manager{
		numShards: numShards,
		shards:    make([]*Shard, numShards),
	}
	for i := 0; i < numShards; i++ {
		m.shards[i] = NewShard(i, DefaultChanSize)
	}
	m.reqPool = sync.Pool{
		New: func() interface{} {
			return &ShardRequest{}
		},
	}
	m.respPool = sync.Pool{
		New: func() interface{} {
			return make(chan resp.Value, 1)
		},
	}
	return m
}

// GetShardIndex calculates the shard index for a given key using FNV-1a hash.
func (m *Manager) GetShardIndex(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32()) % m.numShards
}

// GetShard returns the Shard instance for a given key.
func (m *Manager) GetShard(key string) *Shard {
	idx := m.GetShardIndex(key)
	return m.shards[idx]
}

// GetShardCount returns total number of shards.
func (m *Manager) GetShardCount() int {
	return m.numShards
}

// ExecOnShard executes a closure on the shard corresponding to the given key.
func (m *Manager) ExecOnShard(ctx context.Context, key string, op func(s *Shard) resp.Value) resp.Value {
	idx := m.GetShardIndex(key)
	return m.ExecOnShardIndex(ctx, idx, op)
}

// ExecOnShardIndex executes a closure on a specific shard by index.
func (m *Manager) ExecOnShardIndex(ctx context.Context, idx int, op func(s *Shard) resp.Value) resp.Value {
	if idx < 0 || idx >= m.numShards {
		return resp.NewErrorString("ERR shard index out of range")
	}
	shard := m.shards[idx]

	req := m.reqPool.Get().(*ShardRequest)
	respChan := m.respPool.Get().(chan resp.Value)

	req.Op = op
	req.RespChan = respChan

	select {
	case shard.requestChan <- req:
	case <-ctx.Done():
		m.reqPool.Put(req)
		m.respPool.Put(respChan)
		return resp.NewError(ctx.Err())
	}

	select {
	case res := <-respChan:
		m.reqPool.Put(req)
		m.respPool.Put(respChan)
		return res
	case <-ctx.Done():
		m.reqPool.Put(req)
		m.respPool.Put(respChan)
		return resp.NewError(ctx.Err())
	}
}

// ExecOnAllShards executes an operation across all shards concurrently and aggregates results.
func (m *Manager) ExecOnAllShards(ctx context.Context, op func(s *Shard) resp.Value) []resp.Value {
	results := make([]resp.Value, m.numShards)
	var wg sync.WaitGroup
	wg.Add(m.numShards)

	for i := 0; i < m.numShards; i++ {
		go func(idx int) {
			defer wg.Done()
			results[idx] = m.ExecOnShardIndex(ctx, idx, op)
		}(i)
	}
	wg.Wait()
	return results
}

// Select validates database index switching.
func (m *Manager) Select(db int) error {
	if db < 0 || db >= NumDBs {
		return errors.ErrDBIndexOutOfRange
	}
	return nil
}

// FlushDB clears all keys in the specified database across all shards.
func (m *Manager) FlushDB(ctx context.Context, db int) resp.Value {
	m.ExecOnAllShards(ctx, func(s *Shard) resp.Value {
		s.FlushDB(db)
		return resp.NewSimpleString("OK")
	})
	return resp.NewSimpleString("OK")
}

// FlushAll clears all keys across all databases on all shards.
func (m *Manager) FlushAll(ctx context.Context) resp.Value {
	m.ExecOnAllShards(ctx, func(s *Shard) resp.Value {
		s.FlushAll()
		return resp.NewSimpleString("OK")
	})
	return resp.NewSimpleString("OK")
}

// KeyCount returns the total number of keys in the specified database across all shards.
func (m *Manager) KeyCount(db int) int {
	total := 0
	for _, s := range m.shards {
		total += s.KeyCount(db)
	}
	return total
}

// TotalKeyCount returns the total number of keys across all databases and shards.
func (m *Manager) TotalKeyCount() int {
	total := 0
	for db := 0; db < NumDBs; db++ {
		total += m.KeyCount(db)
	}
	return total
}

// Stop gracefully shuts down all shards.
func (m *Manager) Stop() {
	for _, s := range m.shards {
		s.Stop()
	}
}
