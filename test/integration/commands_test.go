package integration_test

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"

	"redis-go/internal/network"
	"redis-go/internal/protocol/command"
	"redis-go/internal/protocol/resp"
	"redis-go/internal/storage/data"
	"redis-go/internal/storage/shard"
)

func startTestServer(t *testing.T) (*network.Server, string, func()) {
	registry := command.NewRegistry()
	command.RegisterServerCommands(registry)
	data.RegisterStringCommands(registry)

	store := shard.NewManager(16)
	srv := network.NewServer("127.0.0.1:0", registry, store, nil)

	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start test server: %v", err)
	}

	addr := srv.Addr()
	cleanup := func() {
		srv.Stop()
		store.Stop()
	}
	return srv, addr, cleanup
}

func sendCommand(conn net.Conn, cmd string) (resp.Value, error) {
	conn.Write([]byte(cmd + "\r\n"))
	parser := resp.NewParser(bufio.NewReader(conn))
	return parser.Parse()
}

func TestIntegration_Phase1Commands(t *testing.T) {
	_, addr, cleanup := startTestServer(t)
	defer cleanup()

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("failed to connect to server: %v", err)
	}
	defer conn.Close()

	tests := []struct {
		name     string
		cmd      string
		expected string
	}{
		{"PING", "PING", "+PONG"},
		{"ECHO", "ECHO hello", "$5:\"hello\""},
		{"SET", "SET mykey myval", "+OK"},
		{"GET", "GET mykey", "$5:\"myval\""},
		{"EXISTS", "EXISTS mykey", ":1"},
		{"TYPE", "TYPE mykey", "+string"},
		{"INCR", "INCR counter", ":1"},
		{"INCRBY", "INCRBY counter 10", ":11"},
		{"DECR", "DECR counter", ":10"},
		{"STRLEN", "STRLEN mykey", ":5"},
		{"APPEND", "APPEND mykey _extra", ":11"},
		{"GET after APPEND", "GET mykey", "$11:\"myval_extra\""},
		{"DEL", "DEL mykey counter", ":2"},
		{"EXISTS after DEL", "EXISTS mykey", ":0"},
		{"MSET", "MSET k1 v1 k2 v2", "+OK"},
		{"MGET", "MGET k1 k2 k3", "*3[$2:\"v1\", $2:\"v2\", $-1]"},
		{"SELECT DB", "SELECT 1", "+OK"},
		{"GET in DB 1", "GET k1", "$-1"},
		{"SELECT DB 0", "SELECT 0", "+OK"},
		{"GET in DB 0", "GET k1", "$2:\"v1\""},
		{"FLUSHDB", "FLUSHDB", "+OK"},
		{"KEYS after FLUSHDB", "KEYS *", "*0[]"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := sendCommand(conn, tt.cmd)
			if err != nil {
				t.Fatalf("command %s failed with err: %v", tt.cmd, err)
			}
			if res.String() != tt.expected {
				t.Errorf("cmd %q: expected %s, got %s", tt.cmd, tt.expected, res.String())
			}
		})
	}
}

func TestIntegration_ConcurrentClients(t *testing.T) {
	_, addr, cleanup := startTestServer(t)
	defer cleanup()

	numClients := 50
	opsPerClient := 100
	errChan := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		go func(clientID int) {
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				errChan <- fmt.Errorf("client %d dial error: %v", clientID, err)
				return
			}
			defer conn.Close()

			for j := 0; j < opsPerClient; j++ {
				key := fmt.Sprintf("key_%d", clientID)
				val := fmt.Sprintf("val_%d_%d", clientID, j)
				
				res, err := sendCommand(conn, fmt.Sprintf("SET %s %s", key, val))
				if err != nil || res.String() != "+OK" {
					errChan <- fmt.Errorf("client %d SET error: %v, res: %s", clientID, err, res.String())
					return
				}

				res, err = sendCommand(conn, fmt.Sprintf("GET %s", key))
				if err != nil || res.ToString() != val {
					errChan <- fmt.Errorf("client %d GET error: expected %s, got %s", clientID, val, res.ToString())
					return
				}
			}
			errChan <- nil
		}(i)
	}

	for i := 0; i < numClients; i++ {
		if err := <-errChan; err != nil {
			t.Fatalf("concurrent test error: %v", err)
		}
	}
}
