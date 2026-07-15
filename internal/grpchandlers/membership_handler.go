package grpchandlers

import (
	"context"
	"time"

	membershippb "github.com/d2os/d2os/gen/membership"
	"google.golang.org/grpc"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type membershipMutator interface {
	AddNode(id, address string) error
	MarkLeave(id string) error
	MarkDead(id string) error
}

type raftReceiver interface {
	HandleRaftMessage(ctx context.Context, data []byte) error
}

// MembershipHandler implements membership.MembershipServiceServer.
type MembershipHandler struct {
	membershippb.UnimplementedMembershipServiceServer
	manager   membershipMutator
	raft      raftReceiver
	selfID    string
	logger    *zap.Logger
	joinProbe func(ctx context.Context, address string) error
}

// NewMembershipHandler creates a new MembershipHandler.
func NewMembershipHandler(manager membershipMutator, raft raftReceiver, selfID string, logger *zap.Logger) *MembershipHandler {
	return &MembershipHandler{
		manager:   manager,
		raft:      raft,
		selfID:    selfID,
		logger:    logger,
		joinProbe: probeJoinAddress,
	}
}

// CommitMembership applies a membership mutation through the manager/Raft path.
func (h *MembershipHandler) CommitMembership(ctx context.Context, req *membershippb.MembershipEntry) (*membershippb.Ack, error) {
	_ = ctx
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "nil membership entry")
	}
	if req.NodeId == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id required")
	}

	var err error
	switch req.Event {
	case membershippb.MembershipEvent_JOIN:
		if req.Address == "" {
			return nil, status.Error(codes.InvalidArgument, "address required for JOIN")
		}
		if err = h.joinProbe(ctx, req.Address); err != nil {
			h.logger.Warn("membership join validation failed",
				zap.String("node_id", req.NodeId),
				zap.String("address", req.Address),
				zap.Error(err),
			)
			return nil, status.Errorf(codes.FailedPrecondition, "join address unreachable: %v", err)
		}
		err = h.manager.AddNode(req.NodeId, req.Address)
	case membershippb.MembershipEvent_LEAVE:
		err = h.manager.MarkLeave(req.NodeId)
	case membershippb.MembershipEvent_DEAD:
		err = h.manager.MarkDead(req.NodeId)
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown membership event")
	}

	if err != nil {
		h.logger.Warn("membership commit failed",
			zap.String("node_id", req.NodeId),
			zap.String("event", req.Event.String()),
			zap.Error(err),
		)
		return nil, status.Errorf(codes.Internal, "membership commit failed: %v", err)
	}

	return &membershippb.Ack{
		NodeId:    h.selfID,
		Committed: true,
	}, nil
}

// SendRaft accepts a raw raft message envelope and steps the local raft node.
func (h *MembershipHandler) SendRaft(ctx context.Context, req *membershippb.RaftEnvelope) (*membershippb.RaftAck, error) {
	_ = ctx
	if req == nil || len(req.Data) == 0 {
		return nil, status.Error(codes.InvalidArgument, "raft envelope data required")
	}
	if h.raft == nil {
		return nil, status.Error(codes.FailedPrecondition, "raft receiver not configured")
	}
	// Use an internal bounded context instead of the incoming RPC context.
	// This reduces cancellation races when transport callers use short deadlines.
	stepCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	if err := h.raft.HandleRaftMessage(stepCtx, req.Data); err != nil {
		h.logger.Warn("raft message handling failed", zap.Error(err))
		return nil, status.Errorf(codes.Internal, "raft message rejected: %v", err)
	}
	return &membershippb.RaftAck{
		NodeId:   h.selfID,
		Accepted: true,
	}, nil
}

func probeJoinAddress(ctx context.Context, address string) error {
	const timeout = 700 * time.Millisecond
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := grpc.DialContext(probeCtx, address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return err
	}
	return conn.Close()
}
