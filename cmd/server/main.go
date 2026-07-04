package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"redis-go/internal/network"
	"redis-go/internal/persistence/aof"
	"redis-go/internal/persistence/rdb"
	"redis-go/internal/protocol/command"
	"redis-go/internal/storage/data"
	"redis-go/internal/storage/shard"
	"redis-go/pkg/logger"
)

func main() {
	// Initialize logger configuration
	logger.Init()

	port := "6379"
	if p := os.Getenv("PORT"); p != "" {
		port = p
	}
	addr := fmt.Sprintf("0.0.0.0:%s", port)

	logger.Log.Info().Msg("Initializing redis-go server...")

	// 1. Initialize command registry
	// SOLID: Instantiates command dependencies.
	registry := command.NewRegistry()
	command.RegisterServerCommands(registry)
	data.RegisterStringCommands(registry)
	data.RegisterListCommands(registry)

	// Inject the real RDB saver constructor to avoid cyclic imports.
	// LLD Design: Dependency Injection / Constructor Injection hook.
	command.NewRdbSaver = func(store command.Storage) command.RdbSaverInterface {
		return rdb.NewSaver(store)
	}

	// 2. Initialize sharded storage engine (16 shards)
	store := shard.NewManager(16)

	// 3. Recovery Lifecycle: Load RDB snapshot first, then replay AOF log.
	// LLD Design: Data Recovery Lifecycle Pattern.
	// We read the binary snapshot (RDB) first to load the base dataset state.
	// Then, we play back the sequential write log (AOF) to restore any writes
	// since the last snapshot was taken.
	rdbPath := "dump.rdb"
	aofPath := "appendonly.aof"

	logger.Log.Info().Msg("Checking for existing persistence files...")
	if err := rdb.Load(rdbPath, store); err != nil {
		logger.Log.Warn().Err(err).Msg("failed to load RDB snapshot")
	} else {
		logger.Log.Info().Msg("RDB snapshot loaded (if present).")
	}

	if err := aof.Replay(aofPath, registry, store); err != nil {
		logger.Log.Warn().Err(err).Msg("failed to replay AOF log")
	} else {
		logger.Log.Info().Msg("AOF replay complete (if present).")
	}

	// 4. Initialize AOF writer (default sync mode: everysec)
	aofWriter, err := aof.NewWriter(aofPath, "everysec")
	if err != nil {
		logger.Log.Fatal().Err(err).Msg("Failed to initialize AOF writer")
	}

	// 5. Initialize TCP server
	srv := network.NewServer(addr, registry, store, aofWriter)
	if err := srv.Start(); err != nil {
		logger.Log.Fatal().Err(err).Msg("Failed to start server")
	}

	logger.Log.Info().Msgf("Server listening on %s (16 shards, 16 DBs ready)", addr)

	// 6. Graceful shutdown handling
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Log.Info().Msg("Shutting down server gracefully...")
	srv.Stop()
	aofWriter.Close()
	store.Stop()
	logger.Log.Info().Msg("Server stopped.")
}
