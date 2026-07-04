package network

import (
	"context"
	"net"
	"sync"

	"redis-go/internal/network/client"
	"redis-go/internal/persistence/aof"
	"redis-go/internal/protocol/command"
)

// Server represents the Redis TCP server.
// LLD Design: Decouples networking layer from execution logic.
// Concurrency: Implements the "goroutine-per-connection" pattern.
// Every accepted TCP connection is run in a separate concurrent goroutine.
// We use sync.WaitGroup to safely track and wait for active client sessions
// during graceful server shutdown.
// SOLID: Satisfies the Single Responsibility Principle (SRP) by managing
// only the TCP listener socket and lifecycle of network client sessions.
type Server struct {
	addr      string
	listener  net.Listener
	registry  *command.Registry
	store     command.Storage
	aofWriter *aof.Writer
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
}

// NewServer creates a new TCP server instance.
func NewServer(addr string, registry *command.Registry, store command.Storage, aofWriter *aof.Writer) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		addr:      addr,
		registry:  registry,
		store:     store,
		aofWriter: aofWriter,
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Start opens the TCP listener and begins accepting client connections.
func (s *Server) Start() error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = listener

	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.ctx.Done():
				return
			default:
				continue
			}
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			session := client.NewSession(c)
			session.Handle(s.ctx, s.registry, s.store, s.aofWriter)
		}(conn)
	}
}

// Stop gracefully shuts down the TCP server and waits for client sessions to terminate.
func (s *Server) Stop() {
	s.cancel()
	if s.listener != nil {
		s.listener.Close()
	}
	s.wg.Wait()
}

// Addr returns the listening address (useful when binding to port 0 for tests).
func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}
