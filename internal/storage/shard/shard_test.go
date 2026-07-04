package shard_test

import (
	"context"
	"testing"
	"time"

	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage"
	"redis-go/internal/storage/shard"
)

func TestShard_ActorConcurrency(t *testing.T) {
	s := shard.NewShard(0, 100)
	defer s.Stop()

	// 1. Test basic set/get
	s.SetObject(0, "key1", &storage.Object{
		Type:  storage.TypeString,
		Value: []byte("val1"),
	})

	obj, exists := s.GetObject(0, "key1")
	if !exists {
		t.Fatalf("expected key1 to exist")
	}
	if string(obj.Value.([]byte)) != "val1" {
		t.Fatalf("expected val1, got %s", string(obj.Value.([]byte)))
	}

	// 2. Test lazy expiration
	s.SetObject(0, "expired_key", &storage.Object{
		Type:      storage.TypeString,
		Value:     []byte("old"),
		ExpiresAt: time.Now().Add(-1 * time.Second),
	})

	_, exists = s.GetObject(0, "expired_key")
	if exists {
		t.Fatalf("expected expired_key to be lazily evicted")
	}
}

func TestManager_RoutingAndExecution(t *testing.T) {
	ctx := context.Background()
	m := shard.NewManager(16)
	defer m.Stop()

	// Test ExecOnShard
	res := m.ExecOnShard(ctx, "mykey", func(s *shard.Shard) resp.Value {
		s.SetObject(0, "mykey", &storage.Object{
			Type:  storage.TypeString,
			Value: []byte("hello"),
		})
		return resp.NewSimpleString("OK")
	})

	if res.String() != "+OK" {
		t.Fatalf("expected +OK, got %s", res.String())
	}

	// Read it back
	res = m.ExecOnShard(ctx, "mykey", func(s *shard.Shard) resp.Value {
		obj, ok := s.GetObject(0, "mykey")
		if !ok {
			return resp.NewNull()
		}
		return resp.NewBulkString(obj.Value.([]byte))
	})

	if res.ToString() != "hello" {
		t.Fatalf("expected hello, got %s", res.ToString())
	}
}
