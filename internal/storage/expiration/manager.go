package expiration

import (
	"context"
	"sync"
	"time"

	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage/shard"
)

type commandStorageInterface interface {
	GetShardCount() int
	ExecOnShardIndex(ctx context.Context, idx int, op func(s *shard.Shard) resp.Value) resp.Value
}

// Manager runs a background ticker to trigger active key expiration on shards.
type Manager struct {
	store    commandStorageInterface
	stopChan chan struct{}
	wg       sync.WaitGroup
}

// NewManager creates a new expiration manager.
func NewManager(store commandStorageInterface) *Manager {
	return &Manager{
		store:    store,
		stopChan: make(chan struct{}),
	}
}

// Start starts the active expiration background worker loop.
func (m *Manager) Start() {
	m.wg.Add(1)
	go m.loop()
}

// loop runs the background ticker loop.
// Concurrency Pattern: Ticker-based Task Scheduler (Daemon Pattern).
// 1. Ticker-based loop: Iterates every 100ms using a select block over time.Ticker.
// 2. Non-blocking Async Dispatch: We launch a separate concurrent goroutine for each shard's
//    expiration check. This "fire-and-forget" pattern ensures the manager itself never blocks
//    on any slow storage shards.
// 3. Thread-Safety: Since the expiration callback runs inside the shard actor's single-threaded
//    execution loop (`s.ActiveExpireCycle()`), key deletion is 100% thread-safe without locks.
func (m *Manager) loop() {
	defer m.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	ctx := context.Background()

	for {
		select {
		case <-ticker.C:
			// Trigger active expiration across all shards
			numShards := m.store.GetShardCount()
			for i := 0; i < numShards; i++ {
				shardIdx := i
				// Non-blocking fire-and-forget message to shard
				go m.store.ExecOnShardIndex(ctx, shardIdx, func(s *shard.Shard) resp.Value {
					s.ActiveExpireCycle()
					return resp.Value{}
				})
			}
		case <-m.stopChan:
			return
		}
	}
}

// Stop gracefully shuts down the background worker.
func (m *Manager) Stop() {
	close(m.stopChan)
	m.wg.Wait()
}
