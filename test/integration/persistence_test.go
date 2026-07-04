package integration_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"redis-go/internal/network"
	"redis-go/internal/persistence/aof"
	"redis-go/internal/persistence/rdb"
	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage/data"
	"redis-go/internal/storage/shard"
)

func TestIntegration_AOFRecovery(t *testing.T) {
	tempDir := t.TempDir()
	aofPath := filepath.Join(tempDir, "appendonly.aof")

	// 1. Start Server 1, write keys, and stop
	registry1 := command.NewRegistry()
	command.RegisterServerCommands(registry1)
	data.RegisterStringCommands(registry1)

	store1 := shard.NewManager(16)
	aofWriter1, err := aof.NewWriter(aofPath, "always")
	if err != nil {
		t.Fatalf("failed to create AOF writer: %v", err)
	}

	srv1 := network.NewServer("127.0.0.1:0", registry1, store1, aofWriter1)
	if err := srv1.Start(); err != nil {
		t.Fatalf("failed to start server 1: %v", err)
	}
	addr1 := srv1.Addr()

	conn1, err := net.Dial("tcp", addr1)
	if err != nil {
		t.Fatalf("failed to connect to server 1: %v", err)
	}

	_, _ = sendCommand(conn1, "SET recovery_key val_recovery")
	_, _ = sendCommand(conn1, "SET delete_key to_be_deleted")
	_, _ = sendCommand(conn1, "DEL delete_key")
	conn1.Close()

	// Stop Server 1 gracefully (flushes everything to AOF)
	srv1.Stop()
	aofWriter1.Close()
	store1.Stop()

	// 2. Start Server 2 with the same AOF file, recovery should load keys automatically
	registry2 := command.NewRegistry()
	command.RegisterServerCommands(registry2)
	data.RegisterStringCommands(registry2)

	store2 := shard.NewManager(16)

	// Replay AOF
	if err := aof.Replay(aofPath, registry2, store2); err != nil {
		t.Fatalf("AOF Replay failed: %v", err)
	}

	srv2 := network.NewServer("127.0.0.1:0", registry2, store2, nil)
	if err := srv2.Start(); err != nil {
		t.Fatalf("failed to start server 2: %v", err)
	}
	defer func() {
		srv2.Stop()
		store2.Stop()
	}()
	addr2 := srv2.Addr()

	conn2, err := net.Dial("tcp", addr2)
	if err != nil {
		t.Fatalf("failed to connect to server 2: %v", err)
	}
	defer conn2.Close()

	// 3. Verify keys replayed correctly
	res, err := sendCommand(conn2, "GET recovery_key")
	if err != nil || res.ToString() != "val_recovery" {
		t.Errorf("expected val_recovery, got %s (err: %v)", res.ToString(), err)
	}

	res, err = sendCommand(conn2, "GET delete_key")
	if err != nil || !res.Null {
		t.Errorf("expected Nil for delete_key, got %s", res.String())
	}
}

func TestIntegration_RDBSaveLoad(t *testing.T) {
	tempDir := t.TempDir()
	rdbPath := filepath.Join(tempDir, "dump.rdb")

	registry := command.NewRegistry()
	command.RegisterServerCommands(registry)
	data.RegisterStringCommands(registry)
	command.NewRdbSaver = func(store command.Storage) command.RdbSaverInterface {
		return rdb.NewSaver(store)
	}

	store1 := shard.NewManager(16)
	srv := network.NewServer("127.0.0.1:0", registry, store1, nil)
	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}
	addr := srv.Addr()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}

	_, _ = sendCommand(conn, "SET rdb_key rdb_val")

	// Trigger BGSAVE via connection
	// We call BgSave directly in test to wait synchronously or we can call BGSAVE and wait a bit
	saver := rdb.NewSaver(store1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := saver.BgSave(ctx, rdbPath); err != nil {
		t.Fatalf("BgSave failed: %v", err)
	}

	// Poll for RDB file to be renamed and exist (up to 2 seconds)
	found := false
	for i := 0; i < 200; i++ {
		if _, err := os.Stat(rdbPath); err == nil {
			found = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !found {
		t.Fatalf("RDB snapshot file not found after waiting")
	}

	conn.Close()
	srv.Stop()
	store1.Stop()

	// Load RDB in new store
	store2 := shard.NewManager(16)
	defer store2.Stop()

	if err := rdb.Load(rdbPath, store2); err != nil {
		t.Fatalf("RDB Load failed: %v", err)
	}

	// Verify loaded key
	res := store2.ExecOnShard(context.Background(), "rdb_key", func(s *shard.Shard) resp.Value {
		obj, ok := s.GetObject(0, "rdb_key")
		if !ok {
			return resp.NewNull()
		}
		return resp.NewBulkString(obj.Value.([]byte))
	})

	if res.ToString() != "rdb_val" {
		t.Errorf("expected rdb_val, got %s", res.ToString())
	}
}
