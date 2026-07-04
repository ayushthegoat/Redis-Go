package command

import (
	"strings"
	"sync"
)

// Registry manages all registered Redis commands.
// This implements the Open/Closed Principle (O in SOLID):
// The command registry is open for extension (we can add new commands at runtime)
// but closed for modification (we don't need to rewrite the registry or server loop).
type Registry struct {
	mu       sync.RWMutex
	commands map[string]*Command
}

// NewRegistry creates a new command registry.
func NewRegistry() *Registry {
	return &Registry{
		commands: make(map[string]*Command),
	}
}

// Register adds a command to the registry.
func (r *Registry) Register(cmd *Command) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commands[strings.ToUpper(cmd.Name)] = cmd
}

// Lookup finds a command by name (case-insensitive).
func (r *Registry) Lookup(name string) (*Command, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	cmd, ok := r.commands[strings.ToUpper(name)]
	return cmd, ok
}

// All returns all registered commands.
func (r *Registry) All() []*Command {
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := make([]*Command, 0, len(r.commands))
	for _, cmd := range r.commands {
		list = append(list, cmd)
	}
	return list
}
