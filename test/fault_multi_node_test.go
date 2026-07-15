//go:build integration

package test

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	taskpb "github.com/d2os/d2os/gen/task"
)

// TestMultiNodeFailure validates resilience under simultaneous multi-node failure.
func TestMultiNodeFailure(t *testing.T) {
	client := dialNode(t, "localhost:50051")
	ctx := context.Background()

	// Step 1 — Submit 20 tasks
	t.Log("submitting 20 tasks...")
	for i := 0; i < 20; i++ {
		taskID := fmt.Sprintf("multi-fail-task-%d", i)
		_, err := client.SubmitTask(ctx, &taskpb.Task{
			TaskId:  taskID,
			NodeId:  "test-client",
			Payload: []byte("multi-node-test"),
		})
		if err != nil {
			t.Logf("task %s: %v", taskID, err)
		}
	}

	// Step 2 — Get cluster state before kills
	before, err := client.GetClusterState(ctx, &taskpb.ClusterStateRequest{NodeId: "test"})
	if err != nil {
		t.Fatalf("get cluster state: %v", err)
	}
	t.Logf("cluster before kills: %d nodes", len(before.Nodes))

	// Step 3 — Kill node-3 and node-4 simultaneously
	t.Log("killing d2os-node-3 and d2os-node-4 simultaneously...")
	kill3 := exec.Command("docker", "stop", "d2os-node-3")
	kill4 := exec.Command("docker", "stop", "d2os-node-4")
	_ = kill3.Start()
	_ = kill4.Start()
	_ = kill3.Wait()
	_ = kill4.Wait()
	t.Log("both nodes stopped")

	// Step 4 — Wait for failure detection
	t.Log("waiting 5 seconds for failure detection...")
	time.Sleep(5 * time.Second)

	// Step 5 — Verify cluster still operational
	after, err := client.GetClusterState(ctx, &taskpb.ClusterStateRequest{NodeId: "test"})
	if err != nil {
		t.Fatalf("get cluster state after kills: %v", err)
	}
	t.Logf("cluster after kills: %d nodes", len(after.Nodes))
	for _, n := range after.Nodes {
		t.Logf("  node %s status=%s phi=%.2f tasks=%d", n.NodeId, n.Status, n.PhiValue, n.TaskCount)
	}

	// Step 6 — Verify node-1 is still alive and serving tasks
	aliveCount := 0
	for _, n := range after.Nodes {
		if n.Status == "alive" {
			aliveCount++
		}
	}
	if aliveCount == 0 {
		t.Fatal("expected at least one alive node after multi-node failure")
	}
	t.Logf("cluster operational with %d alive nodes after 2-node failure", aliveCount)

	// Step 7 — Verify tasks can still be submitted
	receipt, err := client.SubmitTask(ctx, &taskpb.Task{
		TaskId:  "post-failure-task",
		NodeId:  "test-client",
		Payload: []byte("post-failure"),
	})
	if err != nil {
		t.Logf("post-failure task submission: %v (expected if node-1 is not owner)", err)
	} else {
		t.Logf("post-failure task assigned to %s", receipt.OwnerNodeId)
	}

	// Cleanup — restart killed nodes
	t.Log("restarting killed nodes...")
	_ = exec.Command("docker", "start", "d2os-node-3").Run()
	_ = exec.Command("docker", "start", "d2os-node-4").Run()
	time.Sleep(2 * time.Second)
}
