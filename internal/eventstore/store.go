package eventstore

import (
	"sync"
	"time"
)

// Event represents a cluster event.
type Event struct {
	Timestamp time.Time `json:"timestamp"`
	Type      string    `json:"type"`
	NodeID    string    `json:"node_id"`
	Details   string    `json:"details"`
}

// Store holds the last N events in memory.
type Store struct {
	mu     sync.RWMutex
	events []Event
	maxLen int
}

// New creates a new event store.
func New(maxLen int) *Store {
	if maxLen <= 0 {
		maxLen = 100
	}
	return &Store{
		events: make([]Event, 0, maxLen),
		maxLen: maxLen,
	}
}

// Add appends a new event, evicting oldest if full.
func (s *Store) Add(eventType, nodeID, details string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := Event{
		Timestamp: time.Now(),
		Type:      eventType,
		NodeID:    nodeID,
		Details:   details,
	}
	s.events = append(s.events, e)
	if len(s.events) > s.maxLen {
		s.events = s.events[len(s.events)-s.maxLen:]
	}
}

// All returns a copy of all events, newest first.
func (s *Store) All() []Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Event, len(s.events))
	for i, e := range s.events {
		out[len(s.events)-1-i] = e
	}
	return out
}
