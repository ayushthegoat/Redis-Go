package command

import (
	"context"
	"strings"

	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage/shard"
)

// Session represents the client connection session state.
// This interface implements the Interface Segregation Principle (I in SOLID) and
// the Dependency Inversion Principle (D in SOLID).
// By programming to this segregated interface rather than a bloated concrete connection struct,
// command handlers remain decoupled and have zero dependencies on network execution logic.
type Session interface {
	GetDB() int
	SetDB(db int) error
	InMulti() bool
	SetMulti(bool)
	QueueCommand(cmd *Command, args []resp.Value)
	GetQueuedCommands() []QueuedCommand
	ClearQueuedCommands()
	IsSubscribed() bool
}

// QueuedCommand holds a command queued during a MULTI transaction.
type QueuedCommand struct {
	Cmd  *Command
	Args []resp.Value
}

// Storage represents the backend storage engine interface used by commands.
// This abstraction decouples execution commands from the internal routing and sharding details,
// adhering to the Interface Segregation Principle (ISP) by exposing only necessary data operations.
type Storage interface {
	ExecOnShard(ctx context.Context, key string, op func(s *shard.Shard) resp.Value) resp.Value
	ExecOnShardIndex(ctx context.Context, idx int, op func(s *shard.Shard) resp.Value) resp.Value
	ExecOnAllShards(ctx context.Context, op func(s *shard.Shard) resp.Value) []resp.Value
	Select(db int) error
	FlushDB(ctx context.Context, db int) resp.Value
	FlushAll(ctx context.Context) resp.Value
	GetShardCount() int
	GetShardIndex(key string) int
	KeyCount(db int) int
	TotalKeyCount() int
}

// Handler is the function signature for executing a Redis command.
type Handler func(ctx context.Context, session Session, store Storage, args []resp.Value) resp.Value

// Command represents a registered Redis command with its specification and handler.
// This follows the Command Pattern: it encapsulates a request as an object,
// supporting the Open/Closed Principle (O in SOLID) by allowing new commands to be
// added without editing the parser or network execution loops.
type Command struct {
	Name     string
	Handler  Handler
	Arity    int      // Positive: exact number of args. Negative: minimum number of args (-2 means >= 2).
	Flags    []string // e.g. "readonly", "write", "fast", "admin", "pubsub"
	FirstKey int      // 1-based index of first key (0 if no keys)
	LastKey  int      // 1-based index of last key (-1 for unlimited)
	Step     int      // Step between keys (usually 1)
}

// CheckArity verifies if the given argument count (including command name) is valid.
func (c *Command) CheckArity(argCount int) bool {
	if c.Arity > 0 {
		return argCount == c.Arity
	}
	return argCount >= -c.Arity
}

// IsReadOnly returns true if the command does not modify data.
func (c *Command) IsReadOnly() bool {
	for _, flag := range c.Flags {
		if strings.EqualFold(flag, "readonly") {
			return true
		}
	}
	return false
}

// ExtractKeys extracts all key arguments from the provided argument list based on command metadata.
// Note: args slice here excludes the command name itself (0-indexed in args corresponds to FirstKey=1).
func (c *Command) ExtractKeys(args []resp.Value) []string {
	if c.FirstKey == 0 || len(args) == 0 {
		return nil
	}

	var keys []string
	first := c.FirstKey - 1
	last := c.LastKey - 1

	if last < 0 || last >= len(args) {
		last = len(args) - 1
	}

	step := c.Step
	if step <= 0 {
		step = 1
	}

	for i := first; i <= last && i < len(args); i += step {
		keys = append(keys, args[i].ToString())
	}
	return keys
}
