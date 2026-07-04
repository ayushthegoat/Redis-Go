package rdb

import (
	"context"
	"encoding/binary"
	"io"
	"os"
	"time"

	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage"
	"redis-go/internal/storage/shard"
	"redis-go/pkg/logger"
)

const (
	RdbMagic  = "REDIS-GO"
	ValString = byte(1)
	ValList   = byte(2)
	ValSet    = byte(3)
	ValHash   = byte(4)
)

// Saver coordinates the RDB background saving process.
// LLD Design: Implements the "Atomic Temporary File Renaming" pattern.
// To prevent snapshot file corruption due to a server crash during writing,
// the writer worker dumps bytes into a temp file ("dump.rdb.tmp") and renames
// it atomically to "dump.rdb" via OS-level Rename only after successful serialization.
// Concurrency: Coordinates non-blocking background snapshotting without acquiring locks on shards.
// It sends requests to the shards, which execute the "Chunking/Yielding" loop to stream
// copies of data entries asynchronously.
type Saver struct {
	store commandStorageInterface
}

type commandStorageInterface interface {
	GetShardCount() int
	GetShardIndex(key string) int
	ExecOnShardIndex(ctx context.Context, idx int, op func(s *shard.Shard) resp.Value) resp.Value
}

// NewSaver creates a new RDB saver.
func NewSaver(store commandStorageInterface) *Saver {
	return &Saver{store: store}
}

// BgSave triggers non-blocking background snapshotting across all shards.
func (rs *Saver) BgSave(ctx context.Context, targetPath string) error {
	numShards := rs.store.GetShardCount()
	entryChan := make(chan storage.SnapshotEntry, 5000)
	doneChan := make(chan bool, numShards)

	// Start asynchronous writer worker
	go rs.writerWorker(targetPath, entryChan, doneChan, numShards)

	// Send SnapshotRequest to each shard
	for i := 0; i < numShards; i++ {
		shardIdx := i
		// We execute a brief non-blocking shard op to inject the snapshot request into the shard's channel
		rs.store.ExecOnShardIndex(ctx, shardIdx, func(s *shard.Shard) resp.Value {
			select {
			case s.GetSnapshotChan() <- &storage.SnapshotRequest{EntryChan: entryChan, DoneChan: doneChan}:
			default:
				logger.Log.Warn().Int("shard", shardIdx).Msg("Shard snapshot queue is full")
			}
			return resp.NewSimpleString("OK")
		})
	}

	return nil
}

func (rs *Saver) writerWorker(targetPath string, entryChan chan storage.SnapshotEntry, doneChan <-chan bool, numShards int) {
	tmpPath := targetPath + ".tmp"
	file, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		logger.Log.Error().Err(err).Msg("RDB error: failed to open temp file")
		return
	}

	// 1. Write header
	_, _ = file.Write([]byte(RdbMagic))

	// 2. Consume entries in background
	writerWg := make(chan struct{})
	go func() {
		defer close(writerWg)
		for entry := range entryChan {
			rs.writeEntry(file, entry)
		}
	}()

	// 3. Wait for all shards to report completion
	completedShards := 0
	for completedShards < numShards {
		<-doneChan
		completedShards++
	}

	// Close entry channel to flush writer
	close(entryChan)
	<-writerWg

	// Close temp file and atomically rename to target file
	_ = file.Sync()
	_ = file.Close()

	if err := os.Rename(tmpPath, targetPath); err != nil {
		logger.Log.Error().Err(err).Msg("RDB error: failed to rename temp file")
		return
	}

	logger.Log.Info().Str("path", targetPath).Msg("RDB snapshot saved successfully")
}

func (rs *Saver) writeEntry(w io.Writer, entry storage.SnapshotEntry) {
	// Format:
	// 1 byte: Data Type
	// 4 bytes: DB index (uint32)
	// 8 bytes: Expire timestamp (int64, ms since epoch, 0 if none)
	// 4 bytes: Key length (uint32)
	// N bytes: Key string
	// 4 bytes: Val length (uint32)
	// M bytes: Val bytes (serialized depending on type)

	var typeMarker byte
	var valBytes []byte

	switch entry.Obj.Type {
	case storage.TypeString:
		typeMarker = ValString
		valBytes = entry.Obj.Value.([]byte)
	default:
		// Other types will serialize themselves here in Phase 2
		typeMarker = ValString
		if b, ok := entry.Obj.Value.([]byte); ok {
			valBytes = b
		}
	}

	_ = binary.Write(w, binary.BigEndian, typeMarker)

	var dbIdx uint32 = uint32(entry.DB)
	_ = binary.Write(w, binary.BigEndian, dbIdx)

	var expiresAt int64 = 0
	if !entry.Obj.ExpiresAt.IsZero() {
		expiresAt = entry.Obj.ExpiresAt.UnixNano() / int64(time.Millisecond)
	}
	_ = binary.Write(w, binary.BigEndian, expiresAt)

	keyBytes := []byte(entry.Key)
	var keyLen uint32 = uint32(len(keyBytes))
	_ = binary.Write(w, binary.BigEndian, keyLen)
	_, _ = w.Write(keyBytes)

	var valLen uint32 = uint32(len(valBytes))
	_ = binary.Write(w, binary.BigEndian, valLen)
	_, _ = w.Write(valBytes)
}

// Load RDB file into storage shards.
func Load(targetPath string, store commandStorageInterface) error {
	file, err := os.Open(targetPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // No snapshot to load
		}
		return err
	}
	defer file.Close()

	magic := make([]byte, len(RdbMagic))
	if _, err := io.ReadFull(file, magic); err != nil || string(magic) != RdbMagic {
		return io.ErrUnexpectedEOF
	}

	ctx := context.Background()

	for {
		var typeMarker byte
		err := binary.Read(file, binary.BigEndian, &typeMarker)
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		var dbIdx uint32
		if err := binary.Read(file, binary.BigEndian, &dbIdx); err != nil {
			return err
		}

		var expiresAt int64
		if err := binary.Read(file, binary.BigEndian, &expiresAt); err != nil {
			return err
		}

		var keyLen uint32
		if err := binary.Read(file, binary.BigEndian, &keyLen); err != nil {
			return err
		}

		keyBytes := make([]byte, keyLen)
		if _, err := io.ReadFull(file, keyBytes); err != nil {
			return err
		}
		key := string(keyBytes)

		var valLen uint32
		if err := binary.Read(file, binary.BigEndian, &valLen); err != nil {
			return err
		}

		valBytes := make([]byte, valLen)
		if _, err := io.ReadFull(file, valBytes); err != nil {
			return err
		}

		var expires time.Time
		if expiresAt > 0 {
			expires = time.Unix(0, expiresAt*int64(time.Millisecond))
			if time.Now().After(expires) {
				continue // Skip already expired keys
			}
		}

		// Re-create object depending on typeMarker
		var obj *storage.Object
		switch typeMarker {
		case ValString:
			obj = &storage.Object{
				Type:      storage.TypeString,
				Value:     valBytes,
				ExpiresAt: expires,
			}
		default:
			obj = &storage.Object{
				Type:      storage.TypeString,
				Value:     valBytes,
				ExpiresAt: expires,
			}
		}

		// Store in shard
		shardIdx := store.GetShardIndex(key)
		store.ExecOnShardIndex(ctx, shardIdx, func(s *shard.Shard) resp.Value {
			s.SetObject(int(dbIdx), key, obj)
			return resp.Value{}
		})
	}

	return nil
}
