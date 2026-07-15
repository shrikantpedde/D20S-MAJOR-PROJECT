package membership

import (
	"errors"
	"testing"
)

type raftMock struct {
	entries []MembershipEntry
}

func (r *raftMock) Propose(entry MembershipEntry) error {
	r.entries = append(r.entries, entry)
	return nil
}

type raftErrMock struct{}

func (r *raftErrMock) Propose(entry MembershipEntry) error {
	return errors.New("propose failed")
}

type detectorMock struct {
	deadIDs []string
}

func (d *detectorMock) MarkDead(peerID string) {
	d.deadIDs = append(d.deadIDs, peerID)
}

func TestAddNodeOnlyAfterRaftCommit(t *testing.T) {
	rm := &raftMock{}
	m := NewManager(Config{SelfID: "node-1", SelfAddress: "addr-1"}, rm)
	_ = m.AddNode("node-2", "addr-2")
	if _, ok := m.GetNode("node-2"); ok {
		t.Fatal("node should not exist before commit")
	}
	m.ApplyCommit(rm.entries[0])
	if _, ok := m.GetNode("node-2"); !ok {
		t.Fatal("node should exist after commit")
	}
}

func TestMarkDeadRemovesFromAliveList(t *testing.T) {
	rm := &raftMock{}
	m := NewManager(Config{SelfID: "node-1", SelfAddress: "addr-1"}, rm)
	dm := &detectorMock{}
	m.SetDetector(dm)
	m.ApplyCommit(MembershipEntry{NodeID: "node-2", Address: "addr-2", Event: "JOIN"})
	_ = m.MarkDead("node-2")
	if len(dm.deadIDs) != 0 {
		t.Fatal("detector should not mark dead before commit")
	}
	m.ApplyCommit(rm.entries[len(rm.entries)-1])
	if len(dm.deadIDs) != 1 || dm.deadIDs[0] != "node-2" {
		t.Fatal("detector should mark dead after commit")
	}
	for _, n := range m.GetAliveNodes() {
		if n.ID == "node-2" {
			t.Fatal("dead node returned as alive")
		}
	}
}

func TestMarkDeadProposalFailureDoesNotMarkDetectorDead(t *testing.T) {
	m := NewManager(Config{SelfID: "node-1", SelfAddress: "addr-1"}, &raftErrMock{})
	dm := &detectorMock{}
	m.SetDetector(dm)
	if err := m.MarkDead("node-2"); err == nil {
		t.Fatal("expected mark dead proposal error")
	}
	if len(dm.deadIDs) != 0 {
		t.Fatal("detector must not transition to dead when proposal fails")
	}
}

func TestGetNodeNotFound(t *testing.T) {
	m := NewManager(Config{SelfID: "node-1", SelfAddress: "addr-1"}, &raftMock{})
	if _, ok := m.GetNode("unknown"); ok {
		t.Fatal("expected not found")
	}
}

func TestAddNodeIdempotentWhenAlreadyAlive(t *testing.T) {
	rm := &raftMock{}
	m := NewManager(Config{SelfID: "node-1", SelfAddress: "addr-1"}, rm)
	m.ApplyCommit(MembershipEntry{NodeID: "node-2", Address: "addr-2", Event: "JOIN"})

	if err := m.AddNode("node-2", "addr-2"); err != nil {
		t.Fatalf("unexpected add error: %v", err)
	}
	if len(rm.entries) != 0 {
		t.Fatalf("expected no raft proposal for idempotent JOIN, got %d", len(rm.entries))
	}
}

func TestMarkDeadIdempotentWhenAlreadyDead(t *testing.T) {
	rm := &raftMock{}
	m := NewManager(Config{SelfID: "node-1", SelfAddress: "addr-1"}, rm)
	m.ApplyCommit(MembershipEntry{NodeID: "node-2", Address: "addr-2", Event: "JOIN"})
	m.ApplyCommit(MembershipEntry{NodeID: "node-2", Event: "DEAD"})

	if err := m.MarkDead("node-2"); err != nil {
		t.Fatalf("unexpected mark dead error: %v", err)
	}
	if len(rm.entries) != 0 {
		t.Fatalf("expected no raft proposal for idempotent DEAD, got %d", len(rm.entries))
	}
}
