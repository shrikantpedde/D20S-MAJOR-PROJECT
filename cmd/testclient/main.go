package main

import (
	"context"
	"fmt"
	"log"
	"time"

	taskpb "github.com/d2os/d2os/gen/task"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.Dial("localhost:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	client := taskpb.NewTaskServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Test GetClusterState
	state, err := client.GetClusterState(ctx, &taskpb.ClusterStateRequest{NodeId: "test"})
	if err != nil {
		log.Fatalf("GetClusterState: %v", err)
	}
	fmt.Printf("Cluster has %d nodes:\n", len(state.Nodes))
	for _, n := range state.Nodes {
		fmt.Printf("  - %s (%s) phi=%.2f tasks=%d\n", n.NodeId, n.Status, n.PhiValue, n.TaskCount)
	}

	// Test SubmitTask
	receipt, err := client.SubmitTask(ctx, &taskpb.Task{
		TaskId:  "task-001",
		NodeId:  "test",
		Payload: []byte("hello"),
	})
	if err != nil {
		log.Fatalf("SubmitTask: %v", err)
	}
	fmt.Printf("Task submitted: owner=%s lease_expires=%d\n",
		receipt.OwnerNodeId, receipt.LeaseExpiresUnixMs)
}
