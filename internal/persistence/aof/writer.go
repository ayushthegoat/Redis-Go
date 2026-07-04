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
