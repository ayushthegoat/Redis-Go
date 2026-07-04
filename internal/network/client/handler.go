package client

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"

	"redis-go/internal/persistence/aof"
	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/pkg/errors"
)

// Session manages the state and execution loop for a single connected client.
// LLD Design: Encapsulates connection-specific transaction state (inMulti, queued commands),
// selected database index, and subscription state.
// OOP: Restricts direct access to connection state via getter/setter methods.
// SOLID: Complies with SRP by managing only client session states and routing.
type Session struct {
	conn       net.Conn
	db         int
	inMulti    bool
	queued     []command.QueuedCommand
	subscribed bool
	mu         sync.Mutex
}

// NewSession creates a new client session wrapping a TCP connection.
func NewSession(conn net.Conn) *Session {
	return &Session{
		conn: conn,
		db:   0, // Default to DB 0
	}
}

func (s *Session) GetDB() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db
}

func (s *Session) SetDB(db int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.db = db
	return nil
}

func (s *Session) InMulti() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inMulti
}

func (s *Session) SetMulti(inMulti bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inMulti = inMulti
}

func (s *Session) QueueCommand(cmd *command.Command, args []resp.Value) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queued = append(s.queued, command.QueuedCommand{Cmd: cmd, Args: args})
}

func (s *Session) GetQueuedCommands() []command.QueuedCommand {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.queued
}

func (s *Session) ClearQueuedCommands() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queued = nil
}

func (s *Session) IsSubscribed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subscribed
}

// Handle starts the read-evaluate-print loop for the client connection.
func (s *Session) Handle(ctx context.Context, registry *command.Registry, store command.Storage, aofWriter *aof.Writer) {
	defer s.conn.Close()

	parser := resp.NewParser(s.conn)
	encoder := resp.NewEncoder(s.conn)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		val, err := parser.Parse()
		if err != nil {
			if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
				return
			}
			encoder.Encode(resp.NewError(err))
			encoder.Flush()
			return
		}

		res := s.executeValue(ctx, registry, store, aofWriter, val)
		if err := encoder.Encode(res); err != nil {
			return
		}
		if err := encoder.Flush(); err != nil {
			return
		}
	}
}

func (s *Session) executeValue(ctx context.Context, registry *command.Registry, store command.Storage, aofWriter *aof.Writer, val resp.Value) resp.Value {
	if val.Type != resp.TypeArray || len(val.Array) == 0 {
		return resp.NewError(errors.ErrSyntax)
	}

	cmdVal := val.Array[0]
	cmdName := strings.ToUpper(cmdVal.ToString())
	args := val.Array[1:]

	cmd, ok := registry.Lookup(cmdName)
	if !ok {
		return resp.NewError(errors.UnknownCommandErr(cmdName))
	}

	if !cmd.CheckArity(len(val.Array)) {
		return resp.NewError(errors.WrongArgCountErr(cmdName))
	}

	// Transaction support: if in MULTI and command is not EXEC/DISCARD/MULTI, queue it
	if s.InMulti() && cmdName != "EXEC" && cmdName != "DISCARD" && cmdName != "MULTI" {
		s.QueueCommand(cmd, args)
		return resp.NewSimpleString("QUEUED")
	}

	res := cmd.Handler(ctx, s, store, args)

	// Append to AOF if it was a successful write command
	if res.Type != resp.TypeError && aofWriter != nil && hasWriteFlag(cmd.Flags) {
		aofWriter.Append(s.GetDB(), cmd.Name, args)
	}

	return res
}

func hasWriteFlag(flags []string) bool {
	for _, flag := range flags {
		if strings.EqualFold(flag, "write") {
			return true
		}
	}
	return false
}
