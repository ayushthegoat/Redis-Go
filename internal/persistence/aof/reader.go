package aof

import (
	"context"
	"io"
	"os"
	"strings"

	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/pkg/logger"
)

// ReplaySession implements command.Session to simulate client context during command replay.
type ReplaySession struct {
	db int
}

func (r *ReplaySession) GetDB() int {
	return r.db
}

func (r *ReplaySession) SetDB(db int) error {
	r.db = db
	return nil
}

func (r *ReplaySession) InMulti() bool           { return false }
func (r *ReplaySession) SetMulti(bool)           {}
func (r *ReplaySession) QueueCommand(*command.Command, []resp.Value) {}
func (r *ReplaySession) GetQueuedCommands() []command.QueuedCommand { return nil }
func (r *ReplaySession) ClearQueuedCommands()    {}
func (r *ReplaySession) IsSubscribed() bool      { return false }

// Replay reads the AOF file from the start and executes all write commands on the storage engine.
func Replay(filepath string, registry *command.Registry, store command.Storage) error {
	file, err := os.Open(filepath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // No AOF file to replay
		}
		return err
	}
	defer file.Close()

	parser := resp.NewParser(file)
	session := &ReplaySession{db: 0}
	ctx := context.Background()

	count := 0
	for {
		val, err := parser.Parse()
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		if val.Type != resp.TypeArray || len(val.Array) == 0 {
			continue
		}

		cmdName := strings.ToUpper(val.Array[0].ToString())
		args := val.Array[1:]

		cmd, exists := registry.Lookup(cmdName)
		if !exists {
			logger.Log.Warn().Str("command", cmdName).Msg("unknown command encountered, skipping during AOF replay")
			continue
		}

		// Replay/execute write commands directly
		_ = cmd.Handler(ctx, session, store, args)
		count++
	}

	logger.Log.Info().Int("count", count).Msg("AOF Replay complete")
	return nil
}
