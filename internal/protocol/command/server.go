package command

import (
	"context"
	"fmt"
	"strconv"

	"redis-go/internal/protocol/resp"
	"redis-go/pkg/errors"
)

// RegisterServerCommands registers all server and connection management commands.
func RegisterServerCommands(registry *Registry) {
	registry.Register(&Command{
		Name:     "PING",
		Handler:  handlePing,
		Arity:    -1,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
	registry.Register(&Command{
		Name:     "ECHO",
		Handler:  handleEcho,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
	registry.Register(&Command{
		Name:     "SELECT",
		Handler:  handleSelect,
		Arity:    2,
		Flags:    []string{"readonly", "fast"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
	registry.Register(&Command{
		Name:     "FLUSHDB",
		Handler:  handleFlushDB,
		Arity:    1,
		Flags:    []string{"write"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
	registry.Register(&Command{
		Name:     "FLUSHALL",
		Handler:  handleFlushAll,
		Arity:    1,
		Flags:    []string{"write"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
	registry.Register(&Command{
		Name:     "INFO",
		Handler:  handleInfo,
		Arity:    -1,
		Flags:    []string{"readonly"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
	registry.Register(&Command{
		Name:     "BGSAVE",
		Handler:  handleBgSave,
		Arity:    1,
		Flags:    []string{"admin"},
		FirstKey: 0, LastKey: 0, Step: 0,
	})
}

func handlePing(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value {
	if len(args) > 1 {
		return resp.NewError(errors.WrongArgCountErr("ping"))
	}
	if len(args) == 1 {
		return resp.NewBulkString(args[0].ToBytes())
	}
	return resp.NewSimpleString("PONG")
}

func handleEcho(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value {
	return resp.NewBulkString(args[0].ToBytes())
}

func handleSelect(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value {
	dbIdx, err := strconv.Atoi(args[0].ToString())
	if err != nil {
		return resp.NewError(errors.ErrNotInteger)
	}
	if err := store.Select(dbIdx); err != nil {
		return resp.NewError(err)
	}
	if err := session.SetDB(dbIdx); err != nil {
		return resp.NewError(err)
	}
	return resp.NewSimpleString("OK")
}

func handleFlushDB(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value {
	return store.FlushDB(ctx, session.GetDB())
}

func handleFlushAll(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value {
	return store.FlushAll(ctx)
}

func handleInfo(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value {
	var info fmt.Stringer = infoBuilder(store, session)
	return resp.NewString(info.String())
}

func handleBgSave(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value {
	// Import "redis-go/internal/persistence/rdb" dynamically/inline or we will add at the top.
	// Since we need rdb.NewSaver, we will use the full path or import.
	// Let's import at top or define rdb.Saver.
	saver := NewRdbSaver(store)
	if err := saver.BgSave(ctx, "dump.rdb"); err != nil {
		return resp.NewError(err)
	}
	return resp.NewSimpleString("Background saving started")
}

// Interface wrapper helper for Saver
type RdbSaverInterface interface {
	BgSave(ctx context.Context, targetPath string) error
}

var NewRdbSaver = func(store Storage) RdbSaverInterface {
	// We will inject the real rdb.NewSaver inside main.go or resolve package path.
	// To avoid import cycle, we can use a var or import directly since command doesn't import rdb and rdb imports commandStorageInterface.
	// Command doesn't import persistence/rdb directly in its core, so importing here is 100% fine.
	return nil
}

type infoStruct struct {
	content string
}

func (i infoStruct) String() string {
	return i.content
}

func infoBuilder(store Storage, session Session) infoStruct {
	totalKeys := store.TotalKeyCount()
	return infoStruct{
		content: fmt.Sprintf("# Server\r\nredis_version:7.0.0-redis-go\r\n# Keyspace\r\ndb0:keys=%d,expires=0,avg_ttl=0\r\n", totalKeys),
	}
}
