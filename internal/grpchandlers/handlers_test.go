package grpchandlers

import (
	"context"
	"fmt"
	"testing"
	"time"

	gossippb "github.com/d2os/d2os/gen/gossip"
	taskpb "github.com/d2os/d2os/gen/task"
	"github.com/d2os/d2os/internal/failuredetector"
	"github.com/d2os/d2os/internal/gossip"
	"github.com/d2os/d2os/internal/membership"
	"github.com/d2os/d2os/internal/taskmanager"
	"github.com/d2os/d2os/pkg/hash"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type raftCommitterMock struct {
	entries []membership.MembershipEntry
}

func (r *raftCommitterMock) Propose(entry membership.MembershipEntry) error {
	r.entries = append(r.entries, entry)
	return nil
}

func newMembershipManagerForTest() *membership.Manager {
	return membership.NewManager(membership.Config{
		SelfID:      "node-1",
		SelfAddress: "0.0.0.0:50051",
	}, &raftCommitterMock{})
}

func newTaskHandlerForTest(ring *hash.Ring, mm *membership.Manager, det *failuredetector.Detector, peerAddrs []string) *TaskHandler {
	tm := taskmanager.NewManager(taskmanager.Config{
		SelfID:             "node-1",
		TTL:                30 * time.Second,
		ClockSkewTolerance: 500 * time.Millisecond,
		LoadThreshold:      0.8,
	}, ring, nil)
	return NewTaskHandler(tm, mm, det, "node-1", zap.NewNop(), peerAddrs)
}

func findTaskIDForOwner(t *testing.T, tm *taskmanager.Manager, owner string) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		taskID := fmt.Sprintf("task-%d", i)
		got, err := tm.Assign(taskID)
		if err != nil {
			t.Fatalf("assign failed for %s: %v", taskID, err)
		}
		if got == owner {
			return taskID
		}
	}
	t.Fatalf("could not find task ID mapping to owner %s", owner)
	return ""
}

func TestTaskHandlerSubmitTaskValidation(t *testing.T) {
	ring := hash.NewRing(20)
	ring.AddNode("node-1", 1.0)
	mm := newMembershipManagerForTest()
	det := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1})
	h := newTaskHandlerForTest(ring, mm, det, nil)

	_, err := h.SubmitTask(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil request, got %v", status.Code(err))
	}

	_, err = h.SubmitTask(context.Background(), &taskpb.Task{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty task_id, got %v", status.Code(err))
	}
}

func TestTaskHandlerSubmitTaskLocalSuccess(t *testing.T) {
	ring := hash.NewRing(20)
	ring.AddNode("node-1", 1.0)
	mm := newMembershipManagerForTest()
	det := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1})
	h := newTaskHandlerForTest(ring, mm, det, nil)

	resp, err := h.SubmitTask(context.Background(), &taskpb.Task{
		TaskId:  "task-local",
		Payload: []byte("x"),
	})
	if err != nil {
		t.Fatalf("SubmitTask local failed: %v", err)
	}
	if resp.OwnerNodeId != "node-1" || resp.NodeId != "node-1" {
		t.Fatalf("unexpected receipt: %+v", resp)
	}
}

func TestTaskHandlerSubmitTaskOwnerUnknownReturnsFailedPrecondition(t *testing.T) {
	ring := hash.NewRing(20)
	ring.AddNode("node-1", 1.0)
	ring.AddNode("node-2", 1.0)

	mm := newMembershipManagerForTest()
	// Membership knows node-2 but with unroutable container-local self-address format.
	mm.ApplyCommit(membership.MembershipEntry{NodeID: "node-2", Address: "0.0.0.0:50051", Event: "JOIN"})

	det := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1})
	h := newTaskHandlerForTest(ring, mm, det, nil)

	// Reuse the same manager shape to find a task that maps to node-2.
	tm := taskmanager.NewManager(taskmanager.Config{
		SelfID:             "node-1",
		TTL:                30 * time.Second,
		ClockSkewTolerance: 500 * time.Millisecond,
		LoadThreshold:      0.8,
	}, ring, nil)
	taskID := findTaskIDForOwner(t, tm, "node-2")

	_, err := h.SubmitTask(context.Background(), &taskpb.Task{
		TaskId:  taskID,
		Payload: []byte("x"),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %v (%v)", status.Code(err), err)
	}
}

func TestTaskHandlerTransferTaskNilRequest(t *testing.T) {
	ring := hash.NewRing(20)
	ring.AddNode("node-1", 1.0)
	mm := newMembershipManagerForTest()
	det := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1})
	h := newTaskHandlerForTest(ring, mm, det, nil)

	_, err := h.TransferTask(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil transfer request, got %v", status.Code(err))
	}
}

func TestTaskHandlerGetClusterStateDetectorOverrideDead(t *testing.T) {
	ring := hash.NewRing(20)
	ring.AddNode("node-1", 1.0)
	mm := newMembershipManagerForTest()
	mm.ApplyCommit(membership.MembershipEntry{NodeID: "node-2", Address: "0.0.0.0:50051", Event: "JOIN"})

	det := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1})
	det.MarkDead("node-2")
	h := newTaskHandlerForTest(ring, mm, det, nil)

	resp, err := h.GetClusterState(context.Background(), &taskpb.ClusterStateRequest{NodeId: "probe"})
	if err != nil {
		t.Fatalf("GetClusterState failed: %v", err)
	}
	foundDead := false
	for _, n := range resp.Nodes {
		if n.NodeId == "node-2" {
			foundDead = (n.Status == "dead")
		}
	}
	if !foundDead {
		t.Fatalf("expected node-2 dead override in response, got %+v", resp.Nodes)
	}
}

func TestGossipHandlerAntiEntropyValidationAndSyncDecision(t *testing.T) {
	mm := newMembershipManagerForTest()
	det := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1})
	engine := gossip.NewEngine(gossip.Config{}, "node-1", det)
	h := NewGossipHandler(engine, mm, det, "node-1", zap.NewNop())

	_, err := h.AntiEntropy(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil request, got %v", status.Code(err))
	}

	// Add one extra node so state list is non-empty and deterministic.
	mm.ApplyCommit(membership.MembershipEntry{NodeID: "node-2", Address: "0.0.0.0:50051", Event: "JOIN"})

	// Mismatch digest => full sync needed.
	resp, err := h.AntiEntropy(context.Background(), &gossippb.AntiEntropyRequest{
		NodeId: "node-x",
		Digest: []byte("mismatch"),
	})
	if err != nil {
		t.Fatalf("AntiEntropy mismatch call failed: %v", err)
	}
	if !resp.FullSyncNeeded || len(resp.States) == 0 {
		t.Fatalf("expected full sync with states, got %+v", resp)
	}

	// Matching digest => no full sync.
	digest := digestNodeStates(h.snapshotNodeStates())
	resp2, err := h.AntiEntropy(context.Background(), &gossippb.AntiEntropyRequest{
		NodeId: "node-y",
		Digest: digest,
	})
	if err != nil {
		t.Fatalf("AntiEntropy matching call failed: %v", err)
	}
	if resp2.FullSyncNeeded {
		t.Fatalf("expected no full sync for matching digest, got %+v", resp2)
	}
}
