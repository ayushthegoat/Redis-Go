package shard

import (
	"sync"
	"time"

	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage"
)

const (
	NumDBs           = 16
	snapshotYieldIdx = 500 // Yield to incoming commands every 500 keys during RDB snapshot
)

// ShardRequest represents an operation sent to a shard goroutine.
type ShardRequest struct {
	Op       func(s *Shard) resp.Value
	RespChan chan resp.Value
}

// Shard represents an actor goroutine managing data for all 16 DBs for a slice of the keyspace.
// By processing commands sequentially from requestChan, data access within a shard is 100% mutex-free.
// Shard implements the Actor Pattern (CSP Concurrency Model).
// Each shard runs as a single-threaded background goroutine that owns its data maps.
// Instead of using sync.Mutex (which causes lock contention and latency under high concurrent load),
// clients send execution closures (ShardRequest) over a channel (requestChan).
// Because the loop() function processes requests sequentially, all operations inside the shard
// are 100% thread-safe and mutex-free.
type Shard struct {
	id           int
	databases    [NumDBs]map[string]*storage.Object
	waiters      [NumDBs]map[string][]storage.Waiter
	requestChan  chan *ShardRequest
	snapshotChan chan *storage.SnapshotRequest
	stopChan     chan struct{}
	wg           sync.WaitGroup
}

// NewShard initializes and starts a new storage shard actor.
func NewShard(id int, chanSize int) *Shard {
	s := &Shard{
		id:           id,
		requestChan:  make(chan *ShardRequest, chanSize),
		snapshotChan: make(chan *storage.SnapshotRequest, 1),
		stopChan:     make(chan struct{}),
	}
	for i := 0; i < NumDBs; i++ {
		s.databases[i] = make(map[string]*storage.Object)
		s.waiters[i] = make(map[string][]storage.Waiter)
	}
	s.wg.Add(1)
	go s.loop() // Start the single-threaded actor execution loop
	return s
}

// loop is the core event loop of the shard goroutine.
// Concurrency Pattern: Actor Event Loop with Priority Select.
// 1. Single-Threaded Processing: Processes incoming client queries (requestChan) sequentially,
//    guaranteeing atomic updates to the shard's internal database maps without locks.
// 2. Snapshot Coordination: Intercepts RDB SnapshotRequests. When received, it enters
//    the snapshot iteration loop.
// 3. Chunking/Yielding Snapshotting: Instead of locking the map and dumping all keys
//    (which blocks client requests), the shard yields every 500 keys using a non-blocking
//    select check. If new client requests are waiting, it processes them first to maintain
//    under 10ms response times (p99) before resuming map serialization.
func (s *Shard) loop() {
	defer s.wg.Done()
	for {
		select {
		case req := <-s.requestChan:
			res := req.Op(s)
			select {
			case req.RespChan <- res:
			default:
				// Dropped client connection
			}
		case req := <-s.snapshotChan:
			s.handleSnapshot(req)
		case <-s.stopChan:
			return
		}
	}
}

// handleSnapshot performs a background snapshot using the Chunking/Yielding approach.
// To avoid blocking client commands when iterating over large maps, it checks requestChan every 500 keys.
func (s *Shard) handleSnapshot(req *storage.SnapshotRequest) {
	now := time.Now()
	count := 0

	for dbIdx := 0; dbIdx < NumDBs; dbIdx++ {
		dbMap := s.databases[dbIdx]
		for k, v := range dbMap {
			// Lazy eviction during snapshot
			if v.IsExpired(now) {
				delete(dbMap, k)
				continue
			}

			// Send cloned entry to RDB writer worker
			req.EntryChan <- storage.SnapshotEntry{
				DB:  dbIdx,
				Key: k,
				Obj: v.Clone(),
			}

			count++
			if count%snapshotYieldIdx == 0 {
				// Yield: check if there are pending incoming client commands to keep p99 latency < 10ms
				for {
					select {
					case clientReq := <-s.requestChan:
						res := clientReq.Op(s)
						clientReq.RespChan <- res
					default:
						// No more pending client requests right now, resume map iteration
						goto resume
					}
				}
			resume:
			}
		}
	}
	req.DoneChan <- true
}

// AddWaiter registers a waiter for a key in the given database.
func (s *Shard) AddWaiter(db int, key string, waiter storage.Waiter) {
	if db < 0 || db >= NumDBs {
		return
	}
	s.waiters[db][key] = append(s.waiters[db][key], waiter)
}

// CheckAndNotifyWaiter attempts to pop a waiter and deliver a value to them.
// Returns true if the value was successfully delivered to a waiting client.
func (s *Shard) CheckAndNotifyWaiter(db int, key string, val []byte) bool {
	if db < 0 || db >= NumDBs {
		return false
	}
	waiters := s.waiters[db][key]
	for len(waiters) > 0 {
		waiter := waiters[0]
		waiters = waiters[1:]
		s.waiters[db][key] = waiters

		// Verify client hasn't disconnected or timed out
		if waiter.Ctx.Err() == nil {
			// Deliver value to client
			select {
			case waiter.RespChan <- storage.WaitResult{Key: key, Value: val}:
				return true
			default:
				// If channel is full/blocked, drop waiter and try next
			}
		}
	}
	return false
}

// GetSnapshotChan returns the internal snapshot request channel for this shard.
func (s *Shard) GetSnapshotChan() chan *storage.SnapshotRequest {
	return s.snapshotChan
}

// ActiveExpireCycle samples up to 20 keys with expiration and deletes them if expired.
func (s *Shard) ActiveExpireCycle() {
	now := time.Now()
	// Iterate through databases to find keys to expire
	for dbIdx := 0; dbIdx < NumDBs; dbIdx++ {
		dbMap := s.databases[dbIdx]
		if len(dbMap) == 0 {
			continue
		}

		count := 0
		expiredCount := 0
		// Go's randomized map iteration provides a natural random sample
		for k, v := range dbMap {
			if !v.ExpiresAt.IsZero() {
				count++
				if now.After(v.ExpiresAt) {
					delete(dbMap, k)
					expiredCount++
				}
				if count >= 20 {
					break
				}
			}
		}

		// If more than 25% of sampled keys were expired, sample again on next cycle
		if count > 0 && float64(expiredCount)/float64(count) > 0.25 {
			// Optional: yield/continue sampling
		}
	}
}

// Stop gracefully stops the shard goroutine.
func (s *Shard) Stop() {
	close(s.stopChan)
	s.wg.Wait()
}

// GetDBMap returns the data map for the specified database index.
func (s *Shard) GetDBMap(db int) map[string]*storage.Object {
	if db < 0 || db >= NumDBs {
		return nil
	}
	return s.databases[db]
}

// GetObject retrieves an object from the shard, performing lazy expiration check.
func (s *Shard) GetObject(db int, key string) (*storage.Object, bool) {
	dbMap := s.GetDBMap(db)
	if dbMap == nil {
		return nil, false
	}
	obj, exists := dbMap[key]
	if !exists {
		return nil, false
	}
	if obj.IsExpired(time.Now()) {
		delete(dbMap, key)
		return nil, false
	}
	return obj, true
}

// SetObject stores an object in the shard.
func (s *Shard) SetObject(db int, key string, obj *storage.Object) {
	dbMap := s.GetDBMap(db)
	if dbMap != nil {
		dbMap[key] = obj
	}
}

// DeleteObject removes an object from the shard.
func (s *Shard) DeleteObject(db int, key string) bool {
	dbMap := s.GetDBMap(db)
	if dbMap == nil {
		return false
	}
	_, exists := dbMap[key]
	if exists {
		delete(dbMap, key)
		return true
	}
	return false
}

// FlushDB clears all keys in the given database index on this shard.
func (s *Shard) FlushDB(db int) int {
	dbMap := s.GetDBMap(db)
	if dbMap == nil {
		return 0
	}
	count := len(dbMap)
	s.databases[db] = make(map[string]*storage.Object)
	return count
}

// FlushAll clears all keys across all databases on this shard.
func (s *Shard) FlushAll() int {
	count := 0
	for i := 0; i < NumDBs; i++ {
		count += len(s.databases[i])
		s.databases[i] = make(map[string]*storage.Object)
	}
	return count
}

// KeyCount returns the number of active keys in the specified database on this shard.
func (s *Shard) KeyCount(db int) int {
	dbMap := s.GetDBMap(db)
	if dbMap == nil {
		return 0
	}
	return len(dbMap)
}
