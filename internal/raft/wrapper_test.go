package raft

import (
	"context"
	"testing"
	"time"

	eraft "go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
)

func TestProposeAndApply(t *testing.T) {
	applied := make(chan MembershipEntry, 1)
	rw, err := New(1, []eraft.Peer{{ID: 1}}, func(entry MembershipEntry) {
		applied <- entry
	})
	if err != nil {
		t.Fatalf("new raft wrapper: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Fast tick so election completes quickly
	go rw.Run(ctx, 20*time.Millisecond)

	// Retry proposing every 500ms until it lands or we time out
	// Raft silently drops proposals before leader election completes
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = rw.Propose(MembershipEntry{
					NodeID:      "node-2",
					Event:       "JOIN",
					TimestampMs: time.Now().UnixMilli(),
				})
			}
		}
	}()

	select {
	case ent := <-applied:
		if ent.NodeID != "node-2" || ent.Event != "JOIN" {
			t.Fatalf("unexpected entry: %+v", ent)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("entry not applied in time")
	}
}

func TestMemoryStorageUsed(t *testing.T) {
	rw, err := New(1, []eraft.Peer{{ID: 1}}, nil)
	if err != nil {
		t.Fatalf("new raft wrapper: %v", err)
	}
	if rw.Storage() == nil {
		t.Fatal("expected in-memory raft storage")
	}
}

func TestHandleRaftMessageRejectsInvalidPayload(t *testing.T) {
	rw, err := New(1, []eraft.Peer{{ID: 1}}, nil)
	if err != nil {
		t.Fatalf("new raft wrapper: %v", err)
	}
	if err := rw.HandleRaftMessage(context.Background(), nil); err == nil {
		t.Fatal("expected error for empty raft payload")
	}
}

func TestHandleRaftMessageRejectsWrongTarget(t *testing.T) {
	rw, err := New(1, []eraft.Peer{{ID: 1}}, nil)
	if err != nil {
		t.Fatalf("new raft wrapper: %v", err)
	}
	msg := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 2, To: 3}
	data, err := msg.Marshal()
	if err != nil {
		t.Fatalf("marshal raft message: %v", err)
	}
	if err := rw.HandleRaftMessage(context.Background(), data); err == nil {
		t.Fatal("expected error for wrong raft message target")
	}
}
