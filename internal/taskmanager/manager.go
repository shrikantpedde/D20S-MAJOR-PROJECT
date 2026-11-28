package taskmanager

import (
	"errors"
	"sync"
	"time"

	"github.com/d2os/d2os/pkg/hash"
)

// NotOwnerError indicates the current node is not the task owner.
type NotOwnerError struct {
	OwnerID string
}

func (e *NotOwnerError) Error() string {
	return e.OwnerID
}

func ExtractOwner(err error) (string, bool) {
	var noe *NotOwnerError
	if errors.As(err, &noe) && noe.OwnerID != "" {
		return noe.OwnerID, true
	}
	return "", false
}

// NodeInfo is task manager view of a cluster node.
type NodeInfo struct {
	ID      string
	Address string
	Status  int
	Version uint64
}

// MembershipReader provides membership data to task manager.
type MembershipReader interface {
	GetAliveNodes() []NodeInfo
	GetNode(id string) (NodeInfo, bool)
}

// Config configures task manager behavior.
type Config struct {
	SelfID             string
	TTL                time.Duration
	ClockSkewTolerance time.Duration
	LoadThreshold      float64
}

// Reassignment is a task whose current owner differs from the current ring owner.
type Reassignment struct {
	TaskID         string
	PreviousOwner  string
	OwnerNodeID    string
	Payload        []byte
	RestoreOwner   bool
}

// Manager assigns, tracks, and transfers task ownership.
type Manager struct {
	ring       *hash.Ring
	leases     map[string]Lease
	payloads   map[string][]byte
	mu         sync.RWMutex
	cfg        Config
	selfID     string
	membership MembershipReader
}

// NewManager creates a new task manager instance.
func NewManager(cfg Config, ring *hash.Ring, membership MembershipReader) *Manager {
	return &Manager{
		ring:       ring,
		leases:     make(map[string]Lease),
		payloads:   make(map[string][]byte),
		cfg:        cfg,
		selfID:     cfg.SelfID,
		membership: membership,
	}
}

// Assign resolves owner for a task using load-aware ring lookup.
func (m *Manager) Assign(taskID string) (string, error) {
	// Pass empty loadMap - ring uses registered node weights by default.
	// Overloaded nodes are skipped based on their weight in the ring.
	return m.ring.GetOwnerSkipOverloaded(taskID, map[string]float64{}, m.cfg.LoadThreshold)
}

// Submit stores task and creates lease if current node is owner.
func (m *Manager) Submit(taskID string, payload []byte) (*Lease, error) {
	owner, err := m.Assign(taskID)
	if err != nil {
		return nil, err
	}
	if owner != m.selfID {
		m.mu.Lock()
		m.leases[taskID] = NewLease(taskID, owner, m.cfg.TTL)
		m.payloads[taskID] = append([]byte(nil), payload...)
		m.mu.Unlock()
		return nil, &NotOwnerError{OwnerID: owner}
	}
	lease := NewLease(taskID, owner, m.cfg.TTL)
	m.mu.Lock()
	m.leases[taskID] = lease
	m.payloads[taskID] = append([]byte(nil), payload...)
	m.mu.Unlock()
	return &lease, nil
}

// ValidateLease checks if local lease remains valid.
func (m *Manager) ValidateLease(taskID string) bool {
	m.mu.RLock()
	lease, ok := m.leases[taskID]
	m.mu.RUnlock()
	if !ok {
		return false
	}
	return lease.IsValid(m.selfID, m.cfg.ClockSkewTolerance)
}

// TransferTasks reassigns tasks owned by the dead node and returns new owners.
func (m *Manager) TransferTasks(deadNodeID string) map[string]string {
	// Remove dead node from ring before reassignment.
	m.ring.RemoveNode(deadNodeID)

	m.mu.Lock()
	defer m.mu.Unlock()
	reassigned := make(map[string]string)
	for taskID, lease := range m.leases {
		if lease.OwnerNodeID != deadNodeID {
			continue
		}
		owner, err := m.Assign(taskID)
		if err != nil {
			continue
		}
		newLease := NewLease(taskID, owner, m.cfg.TTL)
		m.leases[taskID] = newLease
		reassigned[taskID] = owner
	}
	return reassigned
}

// PlanRebalance returns payload-backed tasks whose owner changed with the ring,
// plus tasks that need to be restored on a rejoining owner. It does not mutate
// ownership; callers commit each transfer after the receiver accepts the task.
func (m *Manager) PlanRebalance(rejoinedNodeID string) []Reassignment {
	type taskSnapshot struct {
		lease   Lease
		payload []byte
	}

	m.mu.RLock()
	snapshot := make([]taskSnapshot, 0, len(m.leases))
	for taskID, lease := range m.leases {
		payload, ok := m.payloads[taskID]
		if !ok {
			continue
		}
		snapshot = append(snapshot, taskSnapshot{
			lease:   lease,
			payload: append([]byte(nil), payload...),
		})
	}
	m.mu.RUnlock()

	plans := make([]Reassignment, 0)
	for _, task := range snapshot {
		owner, err := m.Assign(task.lease.TaskID)
		if err != nil {
			continue
		}
		restoreOwner := rejoinedNodeID != "" && owner == rejoinedNodeID
		if owner == task.lease.OwnerNodeID && !restoreOwner {
			continue
		}
		plans = append(plans, Reassignment{
			TaskID:        task.lease.TaskID,
			PreviousOwner: task.lease.OwnerNodeID,
			OwnerNodeID:   owner,
			Payload:       task.payload,
			RestoreOwner:  restoreOwner,
		})
	}
	return plans
}

// TaskRecord returns a copy of a task's lease and payload, if locally known.
func (m *Manager) TaskRecord(taskID string) (Lease, []byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	lease, ok := m.leases[taskID]
	if !ok {
		return Lease{}, nil, false
	}
	payload, ok := m.payloads[taskID]
	if !ok {
		return Lease{}, nil, false
	}
	return lease, append([]byte(nil), payload...), true
}

// StoreReplica keeps a backup payload and its latest known owner locally.
// Older lease updates are ignored so delayed replication cannot undo a move.
func (m *Manager) StoreReplica(taskID string, payload []byte, ownerID string, expiresAtUnixNano int64, nonce uint64) bool {
	if taskID == "" || ownerID == "" {
		return false
	}
	lease := Lease{
		TaskID:      taskID,
		OwnerNodeID: ownerID,
		ExpiresAt:   time.Unix(0, expiresAtUnixNano),
		Nonce:       nonce,
	}
	if expiresAtUnixNano <= 0 {
		lease = NewLease(taskID, ownerID, m.cfg.TTL)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if current, ok := m.leases[taskID]; ok && current.ExpiresAt.After(lease.ExpiresAt) {
		return false
	}
	m.leases[taskID] = lease
	m.payloads[taskID] = append([]byte(nil), payload...)
	return true
}

// SetTaskOwner commits a locally known task to the accepted owner/lease.
func (m *Manager) SetTaskOwner(taskID, ownerID string, expiresAtUnixNano int64, nonce uint64) (Lease, bool) {
	if ownerID == "" {
		return Lease{}, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.payloads[taskID]; !ok {
		return Lease{}, false
	}
	if expiresAtUnixNano > 0 {
		if current, ok := m.leases[taskID]; ok && current.ExpiresAt.UnixNano() > expiresAtUnixNano {
			return current, true
		}
	}
	lease := Lease{
		TaskID:      taskID,
		OwnerNodeID: ownerID,
		ExpiresAt:   time.Unix(0, expiresAtUnixNano),
		Nonce:       nonce,
	}
	if expiresAtUnixNano <= 0 {
		lease = NewLease(taskID, ownerID, m.cfg.TTL)
	}
	m.leases[taskID] = lease
	return lease, true
}

// TaskCount returns number of in-memory task payloads.
func (m *Manager) TaskCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, lease := range m.leases {
		if lease.OwnerNodeID == m.selfID {
			count++
		}
	}
	return count
}

// OwnedTasks returns task IDs owned by this node.
func (m *Manager) OwnedTasks() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0)
	for taskID, lease := range m.leases {
		if lease.OwnerNodeID == m.selfID {
			out = append(out, taskID)
		}
	}
	return out
}
