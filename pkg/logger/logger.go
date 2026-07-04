package logger

import (
	"os"
	"strings"
	"time"

	"github.com/rs/zerolog"
)

// Log is the global structured logger instance.
var Log zerolog.Logger

func init() {
	// Default configuration for package-level safety before Init() is called.
	zerolog.TimeFieldFormat = time.RFC3339
	Log = zerolog.New(os.Stdout).With().Timestamp().Logger()
}

// Init configures and initializes the global logger.
func Init() {
	// Parse log level from environment
	levelStr := strings.ToLower(os.Getenv("LOG_LEVEL"))
	level, err := zerolog.ParseLevel(levelStr)
	if err != nil {
		level = zerolog.InfoLevel // Default to info
	}
	zerolog.SetGlobalLevel(level)

	// Configure output format
	format := strings.ToLower(os.Getenv("LOG_FORMAT"))
	if format == "console" {
		Log = zerolog.New(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: "2006-01-02 15:04:05"}).With().Timestamp().Logger()
	} else {
		// Zero allocation JSON logging directly to stdout
		Log = zerolog.New(os.Stdout).With().Timestamp().Logger()
	}
}
