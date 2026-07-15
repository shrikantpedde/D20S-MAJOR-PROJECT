package taskmanager

import (
	"testing"
	"time"

	"github.com/d2os/d2os/pkg/hash"
)

type membershipMock struct {
	nodes map[string]NodeInfo
}

func (m *membershipMock) GetAliveNodes() []NodeInfo {
	out := make([]NodeInfo, 0, len(m.nodes))
	for _, n := range m.nodes {
		out = append(out, n)
	}
	return out
}

func (m *membershipMock) GetNode(id string) (NodeInfo, bool) {
	n, ok := m.nodes[id]
	return n, ok
}

func newManagerForTest(selfID string) *Manager {
	ring := hash.NewRing(150)
	nodes := map[string]NodeInfo{
		"node-1": {ID: "node-1"},
		"node-2": {ID: "node-2"},
		"node-3": {ID: "node-3"},
	}
	for id := range nodes {
		ring.AddNode(id, 1.0)
	}
	return NewManager(Config{SelfID: selfID, TTL: 100 * time.Millisecond, ClockSkewTolerance: 10 * time.Millisecond, LoadThreshold: 0.8}, ring, &membershipMock{nodes: nodes})
}

func TestDeterministicAssignment(t *testing.T) {
	m := newManagerForTest("node-1")
	first, err := m.Assign("task-a")
	if err != nil {
		t.Fatalf("assign: %v", err)
	}
	for i := 0; i < 100; i++ {
		owner, err := m.Assign("task-a")
		if err != nil {
			t.Fatalf("assign: %v", err)
		}
		if owner != first {
			t.Fatal("non-deterministic assignment")
		}
	}
}

func TestValidLeaseAccepted(t *testing.T) {
	m := newManagerForTest("node-1")
	lease := NewLease("task-1", "node-1", time.Second)
	m.leases["task-1"] = lease
	if !m.ValidateLease("task-1") {
		t.Fatal("expected valid lease")
	}
}

func TestExpiredLeaseRejected(t *testing.T) {
	m := newManagerForTest("node-1")
	lease := NewLease("task-1", "node-1", 1*time.Millisecond)
	m.leases["task-1"] = lease
	time.Sleep(15 * time.Millisecond)
	if m.ValidateLease("task-1") {
		t.Fatal("expected expired lease to be invalid")
	}
}

func TestWrongOwnerRejected(t *testing.T) {
	m := newManagerForTest("node-1")
	lease := NewLease("task-1", "node-2", time.Second)
	m.leases["task-1"] = lease
	if m.ValidateLease("task-1") {
		t.Fatal("expected invalid owner")
	}
}

func TestTransferReassignsAllTasks(t *testing.T) {
	m := newManagerForTest("node-1")
	m.leases["task-1"] = NewLease("task-1", "node-3", time.Second)
	m.leases["task-2"] = NewLease("task-2", "node-3", time.Second)
	reassigned := m.TransferTasks("node-3")
	if len(reassigned) != 2 {
		t.Fatalf("expected 2 reassignments, got %d", len(reassigned))
	}
	for _, lease := range m.leases {
		if lease.OwnerNodeID == "node-3" {
			t.Fatal("dead owner still assigned")
		}
	}
}
