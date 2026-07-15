package membership

import (
	"errors"
	"sync"
	"time"

	"github.com/d2os/d2os/internal/failuredetector"
)

// MembershipEntry represents a Raft-committed membership mutation.
type MembershipEntry struct {
	NodeID      string
	Address     string
	Event       string
	TimestampMs int64
}

// NodeInfo represents current membership state for a node.
type NodeInfo struct {
	ID      string
	Address string
	Status  failuredetector.NodeStatus
	Version uint64
}

// Config describes manager-local identity.
type Config struct {
	SelfID      string
	SelfAddress string
}

// DeadMarker marks detector-level dead state.
type DeadMarker interface {
	MarkDead(peerID string)
}

// RaftCommitter proposes membership entries for replication.
type RaftCommitter interface {
	Propose(entry MembershipEntry) error
}

// Manager maintains membership state from Raft commits.
type Manager struct {
	mu       sync.RWMutex
	nodes    map[string]*NodeInfo
	raft     RaftCommitter
	cfg      Config
	detector DeadMarker
}

// NewManager creates a membership manager.
func NewManager(cfg Config, raft RaftCommitter) *Manager {
	m := &Manager{
		nodes: make(map[string]*NodeInfo),
		raft:  raft,
		cfg:   cfg,
	}
	m.nodes[cfg.SelfID] = &NodeInfo{ID: cfg.SelfID, Address: cfg.SelfAddress, Status: failuredetector.StatusAlive, Version: 1}
	return m
}

// SetDetector binds the failure detector for explicit dead transitions.
func (m *Manager) SetDetector(detector DeadMarker) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.detector = detector
}

// AddNode proposes a join entry.
func (m *Manager) AddNode(id, address string) error {
	if m.raft == nil {
		return errors.New("raft committer not configured")
	}
	m.mu.RLock()
	if cur, ok := m.nodes[id]; ok {
		// Idempotent fast-path: if already alive with same (or unspecified) address,
		// avoid proposing redundant JOIN entries.
		if cur.Status == failuredetector.StatusAlive && (address == "" || cur.Address == address) {
			m.mu.RUnlock()
			return nil
		}
	}
	m.mu.RUnlock()
	return m.raft.Propose(MembershipEntry{NodeID: id, Address: address, Event: "JOIN", TimestampMs: time.Now().UnixMilli()})
}

// ForceJoin proposes a JOIN entry even if the node is already marked alive locally.
func (m *Manager) ForceJoin(id, address string) error {
	if m.raft == nil {
		return errors.New("raft committer not configured")
	}
	return m.raft.Propose(MembershipEntry{NodeID: id, Address: address, Event: "JOIN", TimestampMs: time.Now().UnixMilli()})
}

// MarkLeave proposes a leave entry.
func (m *Manager) MarkLeave(id string) error {
	if m.raft == nil {
		return errors.New("raft committer not configured")
	}
	m.mu.RLock()
	if cur, ok := m.nodes[id]; ok && cur.Status == failuredetector.StatusSuspected {
		m.mu.RUnlock()
		return nil
	}
	m.mu.RUnlock()
	return m.raft.Propose(MembershipEntry{NodeID: id, Event: "LEAVE", TimestampMs: time.Now().UnixMilli()})
}

// MarkDead proposes a dead entry; detector state is updated on commit.
func (m *Manager) MarkDead(id string) error {
	if m.raft == nil {
		return errors.New("raft committer not configured")
	}
	m.mu.RLock()
	if cur, ok := m.nodes[id]; ok && cur.Status == failuredetector.StatusDead {
		m.mu.RUnlock()
		return nil
	}
	m.mu.RUnlock()
	return m.raft.Propose(MembershipEntry{NodeID: id, Event: "DEAD", TimestampMs: time.Now().UnixMilli()})
}

// ApplyCommit applies a Raft-committed membership entry.
func (m *Manager) ApplyCommit(entry MembershipEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.nodes[entry.NodeID]
	if !ok {
		cur = &NodeInfo{ID: entry.NodeID, Address: entry.Address}
		m.nodes[entry.NodeID] = cur
	}
	cur.Version++
	if entry.Address != "" {
		cur.Address = entry.Address
	}
	switch entry.Event {
	case "JOIN":
		cur.Status = failuredetector.StatusAlive
	case "LEAVE":
		cur.Status = failuredetector.StatusSuspected
	case "DEAD":
		cur.Status = failuredetector.StatusDead
		if m.detector != nil {
			m.detector.MarkDead(entry.NodeID)
		}
	}
}

// GetAliveNodes returns nodes currently marked alive.
func (m *Manager) GetAliveNodes() []NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]NodeInfo, 0)
	for _, n := range m.nodes {
		if n.Status == failuredetector.StatusAlive {
			out = append(out, *n)
		}
	}
	return out
}

// GetNode returns a node by ID.
func (m *Manager) GetNode(id string) (NodeInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.nodes[id]
	if !ok {
		return NodeInfo{}, false
	}
	return *n, true
}

// AllNodes returns all nodes.
func (m *Manager) AllNodes() []NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]NodeInfo, 0, len(m.nodes))
	for _, n := range m.nodes {
		out = append(out, *n)
	}
	return out
}

// SelfAddress returns this node's own address.
func (m *Manager) SelfAddress() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if n, ok := m.nodes[m.cfg.SelfID]; ok {
		return n.Address
	}
	return m.cfg.SelfAddress
}
