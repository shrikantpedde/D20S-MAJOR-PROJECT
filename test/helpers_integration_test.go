//go:build integration

package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	membershippb "github.com/d2os/d2os/gen/membership"
	taskpb "github.com/d2os/d2os/gen/task"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func dialNode(t *testing.T, addr string) taskpb.TaskServiceClient {
	t.Helper()
	conn, err := grpc.Dial(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
		grpc.WithTimeout(5*time.Second),
	)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return taskpb.NewTaskServiceClient(conn)
}

func dialMembershipNode(t *testing.T, addr string) membershippb.MembershipServiceClient {
	t.Helper()
	conn, err := grpc.Dial(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
		grpc.WithTimeout(5*time.Second),
	)
	if err != nil {
		t.Fatalf("dial membership %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return membershippb.NewMembershipServiceClient(conn)
}

func forceMembershipEventWithRetry(
	ctx context.Context,
	nodeID string,
	address string,
	event membershippb.MembershipEvent,
	maxWait time.Duration,
) error {
	deadline := time.Now().Add(maxWait)
	var lastErr error

	for time.Now().Before(deadline) {
		// Keep each attempt bounded so integration tests cannot hang indefinitely.
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)

		conn, err := grpc.DialContext(
			attemptCtx,
			"localhost:50051",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		if err == nil {
			client := membershippb.NewMembershipServiceClient(conn)
			req := &membershippb.MembershipEntry{
				NodeId:          nodeID,
				Address:         address,
				Event:           event,
				TimestampUnixMs: time.Now().UnixMilli(),
			}
			_, err = client.CommitMembership(attemptCtx, req)
			_ = conn.Close()
		}
		cancel()

		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(1500 * time.Millisecond)
	}

	return fmt.Errorf("all forced %s commit attempts failed (last error: %w)", event.String(), lastErr)
}
