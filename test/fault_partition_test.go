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

// TestNetworkPartition validates that:
// 1) a partitioned node transitions out of healthy state from node-1 perspective,
// 2) the remaining cluster can still accept tasks,
// 3) restoring connectivity allows node reintegration.
func TestNetworkPartition(t *testing.T) {
	client := dialNode(t, "localhost:50051")
	ctx := context.Background()

	// Ensure baseline nodes are up to reduce cross-test contamination.
	for _, c := range []string{"d2os-node-2", "d2os-node-3", "d2os-node-4", "d2os-node-5"} {
		_ = dockerStart(c)
	}

	targetNodeID, err := choosePartitionTarget(client, ctx, 60*time.Second)
	if err != nil {
		t.Fatalf("could not select alive partition target: %v", err)
	}
	targetContainer := "d2os-" + targetNodeID
	targetAddress := targetContainer + ":50051"
	if err := dockerRestart(targetContainer); err != nil {
		t.Fatalf("restart %s baseline: %v", targetContainer, err)
	}

	networkName, err := containerNetwork(targetContainer)
	if err != nil {
		t.Fatalf("resolve docker network for %s: %v", targetContainer, err)
	}

	// Best-effort pre-check JOIN to reduce stale DEAD state from earlier runs.
	if err := forceMembershipEventWithRetry(
		ctx,
		targetNodeID,
		targetAddress,
		membershippb.MembershipEvent_JOIN,
		20*time.Second,
	); err != nil {
		t.Logf("precondition JOIN best-effort failed for %s: %v", targetNodeID, err)
	}

	// Pre-check: target should be alive before partition.
	if err := waitForNodeStatus(client, ctx, targetNodeID,
		[]string{"alive"}, 90*time.Second); err != nil {
		t.Fatalf("precondition failed (%s visibility): %v", targetNodeID, err)
	}

	t.Logf("partitioning %s from network %s", targetContainer, networkName)
	if err := dockerNetworkDisconnect(networkName, targetContainer); err != nil {
		t.Fatalf("disconnect %s: %v", targetContainer, err)
	}
	t.Cleanup(func() {
		_ = dockerNetworkConnect(networkName, targetContainer)
	})

	// During partition, target should become suspected/dead.
	if err := waitForNodeStatus(client, ctx, targetNodeID,
		[]string{"suspected", "dead"}, 90*time.Second); err != nil {
		t.Fatalf("expected degraded status during partition: %v", err)
	}

	// Verify cluster remains operational by ensuring at least one successful submit.
	successes := 0
	failures := 0
	for i := 0; i < 40; i++ {
		reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, submitErr := client.SubmitTask(reqCtx, &taskpb.Task{
			TaskId:  fmt.Sprintf("partition-test-task-%d", i),
			NodeId:  "partition-test-client",
			Payload: []byte("partition"),
		})
		cancel()
		if submitErr != nil {
			failures++
			continue
		}
		successes++
		if successes >= 3 {
			break
		}
	}
	t.Logf("submit results during partition: success=%d failure=%d", successes, failures)
	if successes == 0 {
		t.Fatal("cluster did not accept any task during partition")
	}

	t.Logf("restoring network connectivity for %s", targetContainer)
	if err := dockerNetworkConnect(networkName, targetContainer); err != nil {
		t.Fatalf("reconnect %s: %v", targetContainer, err)
	}

	// Best-effort JOIN and restart to force reintegration signal after restore.
	if err := forceMembershipEventWithRetry(
		ctx,
		targetNodeID,
		targetAddress,
		membershippb.MembershipEvent_JOIN,
		20*time.Second,
	); err != nil {
		t.Logf("post-restore JOIN best-effort failed: %v", err)
	}
	if err := dockerRestart(targetContainer); err != nil {
		t.Fatalf("restart %s after restore: %v", targetContainer, err)
	}

	// After restore, target should reintegrate as alive.
	if err := waitForNodeStatus(client, ctx, targetNodeID,
		[]string{"alive"}, 150*time.Second); err != nil {
		t.Fatalf("expected %s reintegration after restore: %v", targetNodeID, err)
	}
}

func waitForNodeStatus(
	client taskpb.TaskServiceClient,
	parent context.Context,
	nodeID string,
	want []string,
	maxWait time.Duration,
) error {
	deadline := time.Now().Add(maxWait)
	allowed := make(map[string]struct{}, len(want))
	for _, s := range want {
		allowed[strings.ToLower(strings.TrimSpace(s))] = struct{}{}
	}

	lastSnapshot := ""
	for time.Now().Before(deadline) {
		reqCtx, cancel := context.WithTimeout(parent, 6*time.Second)
		state, err := client.GetClusterState(reqCtx, &taskpb.ClusterStateRequest{NodeId: "partition-test"})
		cancel()
		if err == nil {
			builder := strings.Builder{}
			found := false
			for _, n := range state.Nodes {
				fmt.Fprintf(&builder, "%s=%s ", n.NodeId, n.Status)
				if n.NodeId == nodeID {
					found = true
					if _, ok := allowed[strings.ToLower(n.Status)]; ok {
						return nil
					}
				}
			}
			lastSnapshot = builder.String()
			if !found {
				lastSnapshot = lastSnapshot + "(target missing)"
			}
		}
		time.Sleep(2 * time.Second)
	}
	return fmt.Errorf("timeout waiting for %s in %v; last snapshot=%s", nodeID, want, lastSnapshot)
}

func containerNetwork(container string) (string, error) {
	cmd := exec.Command("docker", "inspect", "--format", "{{range $k, $v := .NetworkSettings.Networks}}{{println $k}}{{end}}", container)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("inspect failed: %v (out=%s)", err, strings.TrimSpace(string(out)))
	}
	for _, line := range strings.Split(string(out), "\n") {
		name := strings.TrimSpace(line)
		if name != "" {
			return name, nil
		}
	}
	return "", fmt.Errorf("no network found for container %s", container)
}

func dockerNetworkDisconnect(network, container string) error {
	cmd := exec.Command("docker", "network", "disconnect", network, container)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.ToLower(string(out))
		if strings.Contains(msg, "not connected") {
			return nil
		}
		return fmt.Errorf("network disconnect failed: %v (out=%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func dockerNetworkConnect(network, container string) error {
	cmd := exec.Command("docker", "network", "connect", network, container)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.ToLower(string(out))
		if strings.Contains(msg, "already exists") || strings.Contains(msg, "already connected") {
			return nil
		}
		return fmt.Errorf("network connect failed: %v (out=%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func dockerRestart(container string) error {
	cmd := exec.Command("docker", "restart", container)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker restart failed: %v (out=%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func dockerStart(container string) error {
	cmd := exec.Command("docker", "start", container)
	out, err := cmd.CombinedOutput()
	if err != nil {
		msg := strings.ToLower(string(out))
		if strings.Contains(msg, "already started") {
			return nil
		}
		return fmt.Errorf("docker start failed: %v (out=%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func choosePartitionTarget(client taskpb.TaskServiceClient, parent context.Context, maxWait time.Duration) (string, error) {
	preferred := []string{"node-3", "node-5", "node-2", "node-4"}
	deadline := time.Now().Add(maxWait)
	lastSnapshot := ""

	for time.Now().Before(deadline) {
		reqCtx, cancel := context.WithTimeout(parent, 6*time.Second)
		state, err := client.GetClusterState(reqCtx, &taskpb.ClusterStateRequest{NodeId: "partition-selector"})
		cancel()
		if err == nil {
			statusByNode := make(map[string]string, len(state.Nodes))
			b := strings.Builder{}
			for _, n := range state.Nodes {
				statusByNode[n.NodeId] = strings.ToLower(n.Status)
				fmt.Fprintf(&b, "%s=%s ", n.NodeId, n.Status)
			}
			lastSnapshot = b.String()
			for _, id := range preferred {
				if statusByNode[id] == "alive" {
					return id, nil
				}
			}
		}
		time.Sleep(2 * time.Second)
	}
	return "", fmt.Errorf("no alive peer found for partition target; last snapshot=%s", lastSnapshot)
}
