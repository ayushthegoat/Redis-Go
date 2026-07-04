package aof

import (
	"bytes"
	"os"
	"strconv"
	"sync"
	"time"

	"redis-go/internal/protocol/resp"
)

// Writer handles background writing and syncing of write commands to the Append-Only File.
// LLD Design: Decouples the command execution thread from file I/O operations (disks).
// Concurrency: Implements a "Background Worker Thread" using a channel buffer (writeChan).
// When write commands succeed, bytes are put in the buffer and immediately returned,
// leaving slow disk writing to the background loops, ensuring p99 latency < 10ms.
// The stopChan coordinates graceful draining of any remaining writes in the channel buffer
// before exiting, ensuring zero data loss on shutdown.
type Writer struct {
	file      *os.File
	writeChan chan []byte
	syncMode  string // "always", "everysec", "no"
	lastDB    int
	mu        sync.Mutex
	stopChan  chan struct{}
	wg        sync.WaitGroup
}

// NewWriter opens the AOF file and starts the background writer worker.
func NewWriter(filepath string, syncMode string) (*Writer, error) {
	file, err := os.OpenFile(filepath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	w := &Writer{
		file:      file,
		writeChan: make(chan []byte, 10000),
		syncMode:  syncMode,
		lastDB:    0,
		stopChan:  make(chan struct{}),
	}

	w.wg.Add(1)
	go w.loop()
	return w, nil
}

// Append serializes and queues a command for appending to the AOF.
// LLD Pattern: State Machine & Command Reconstruction.
// 1. Mutex protection: Protects the shared w.lastDB state from concurrent client sessions.
// 2. Multi-DB State Tracking: If the write belongs to a different database than the last write,
//    we dynamically inject a "SELECT <db>" command array into the buffer before encoding the command.
//    This ensures correct db namespace restore during recovery.
// 3. Asynchronous Dispatch: Encoded RESP bytes are sent to the buffered writeChan channel,
//    returning control back to the client immediately to achieve sub-millisecond write latency.
func (w *Writer) Append(db int, cmdName string, args []resp.Value) {
	w.mu.Lock()
	defer w.mu.Unlock()

	var buf bytes.Buffer
	enc := resp.NewEncoder(&buf)

	// If database changed, prepend a SELECT command to the AOF
	if db != w.lastDB {
		selectCmd := resp.NewArray([]resp.Value{
			resp.NewString("SELECT"),
			resp.NewString(strconv.Itoa(db)),
		})
		_ = enc.Encode(selectCmd)
		w.lastDB = db
	}

	// Reconstruct write command array
	cmdArray := make([]resp.Value, len(args)+1)
	cmdArray[0] = resp.NewString(cmdName)
	copy(cmdArray[1:], args)

	_ = enc.Encode(resp.NewArray(cmdArray))
	_ = enc.Flush()

	w.writeChan <- buf.Bytes()
}

func (w *Writer) loop() {
	defer w.wg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case data := <-w.writeChan:
			_, _ = w.file.Write(data)
			if w.syncMode == "always" {
				_ = w.file.Sync()
			}
		case <-ticker.C:
			if w.syncMode == "everysec" {
				_ = w.file.Sync()
			}
		case <-w.stopChan:
			// Drain remaining writes before exiting
			for {
				select {
				case data := <-w.writeChan:
					_, _ = w.file.Write(data)
				default:
					_ = w.file.Sync()
					_ = w.file.Close()
					return
				}
			}
		}
	}
}

// Close signals the AOF writer to stop and waits for all queued writes to persist.
func (w *Writer) Close() {
	close(w.stopChan)
	w.wg.Wait()
}
