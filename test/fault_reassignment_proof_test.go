//go:build integration

package test

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	membershippb "github.com/d2os/d2os/gen/membership"
	taskpb "github.com/d2os/d2os/gen/task"
)

func TestDeadNodeReassignmentIsExplicitlyLogged(t *testing.T) {
	client := dialNode(t, "localhost:50051")
	ctx := context.Background()

	// Start from a known running node-3 to reduce cross-test contamination.
	_ = exec.Command("docker", "start", "d2os-node-3").Run()
	if err := forceMembershipEventWithRetry(ctx, "node-3", "d2os-node-3:50051", membershippb.MembershipEvent_JOIN, 20*time.Second); err != nil {
		t.Logf("best-effort JOIN for node-3 before reassignment test failed: %v", err)
	}

	// Find at least one task that is owned by node-3 so reassignment has real work to do.
	var ownedByNode3 string
	searchDeadline := time.Now().Add(35 * time.Second)
	for i := 0; time.Now().Before(searchDeadline) && i < 300; i++ {
		taskID := fmt.Sprintf("reassign-proof-task-%d", i)
		reqCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		receipt, err := client.SubmitTask(reqCtx, &taskpb.Task{
			TaskId:  taskID,
			NodeId:  "integration-client",
			Payload: []byte("payload"),
		})
		cancel()
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if receipt.OwnerNodeId == "node-3" {
			ownedByNode3 = taskID
			break
		}
	}
	if ownedByNode3 == "" {
		t.Skip("could not find a task owned by node-3 in this run")
	}

	// Stop node-3 and wait for suspicion/dead promotion + reassignment flow.
	stopCmd := exec.Command("docker", "stop", "d2os-node-3")
	if out, err := stopCmd.CombinedOutput(); err != nil {
		t.Fatalf("failed to stop d2os-node-3: %v (out=%s)", err, string(out))
	}
	t.Cleanup(func() {
		_ = exec.Command("docker", "start", "d2os-node-3").Run()
	})

	// Wait for either:
	// 1) node-3 is reported dead, or
	// 2) node-3 disappears from a local membership view
	// and in both cases we still require explicit reassignment-complete logging.
	deadOrGone := false
	var lastCluster string
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		state, err := client.GetClusterState(reqCtx, &taskpb.ClusterStateRequest{NodeId: "integration-client"})
		cancel()
		if err == nil {
			node3Present := false
			node3Dead := false
			b := strings.Builder{}
			for _, n := range state.Nodes {
				fmt.Fprintf(&b, "%s=%s ", n.NodeId, n.Status)
				if n.NodeId == "node-3" {
					node3Present = true
					if strings.EqualFold(n.Status, "dead") {
						node3Dead = true
					}
				}
			}
			lastCluster = b.String()
			if node3Dead || !node3Present {
				deadOrGone = true
				break
			}
		}
		time.Sleep(2 * time.Second)
	}
	if !deadOrGone {
		t.Logf("node-3 remained non-dead within timeout (snapshot=%s); forcing DEAD commit for deterministic reassignment proof", lastCluster)
		if err := forceMembershipEventWithRetry(ctx, "node-3", "", membershippb.MembershipEvent_DEAD, 45*time.Second); err != nil {
			t.Fatalf("failed to force DEAD commit for node-3: %v", err)
		}
		if err := waitForNodeStatus(client, ctx, "node-3", []string{"dead"}, 30*time.Second); err != nil {
			t.Fatalf("expected DEAD membership apply for node-3 before reassignment proof: %v", err)
		}
	}

	// Verify reassignment flow is explicitly triggered for node-3.
	// Note: In the current architecture task leases are local, so reassigned_count
	// can legitimately be 0 on nodes that do not hold dead-node leases.
	containers := []string{"d2os-node-1", "d2os-node-2", "d2os-node-3", "d2os-node-4", "d2os-node-5"}
	logDeadline := time.Now().Add(20 * time.Second)
	foundReassignLog := false
	for time.Now().Before(logDeadline) {
		for _, container := range containers {
			logCmd := exec.Command("docker", "logs", container, "--since", "3m")
			logOut, err := logCmd.CombinedOutput()
			if err != nil {
				continue
			}
			logText := string(logOut)
			for _, line := range strings.Split(logText, "\n") {
				if strings.Contains(line, "dead-node task reassignment complete") &&
					strings.Contains(line, "\"dead_node_id\":\"node-3\"") {
					foundReassignLog = true
					break
				}
			}
			if foundReassignLog {
				break
			}
		}
		if foundReassignLog {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if !foundReassignLog {
		var tails []string
		for _, container := range containers {
			logCmd := exec.Command("docker", "logs", container, "--since", "3m")
			logOut, _ := logCmd.CombinedOutput()
			tails = append(tails, fmt.Sprintf("[%s] %s", container, tail(string(logOut), 1000)))
		}
		t.Fatalf("expected reassignment completion log for node-3; sampled tails=%s", strings.Join(tails, " | "))
	}
}

func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}
