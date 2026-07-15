package grpchandlers

import (
	"context"
	"errors"
	"testing"

	membershippb "github.com/d2os/d2os/gen/membership"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type membershipMutatorMock struct {
	addErr   error
	leaveErr error
	deadErr  error

	addCalls   []struct{ id, address string }
	leaveCalls []string
	deadCalls  []string
}

type raftReceiverMock struct {
	lastPayload []byte
	err         error
}

func (r *raftReceiverMock) HandleRaftMessage(ctx context.Context, data []byte) error {
	_ = ctx
	r.lastPayload = append([]byte(nil), data...)
	return r.err
}

func (m *membershipMutatorMock) AddNode(id, address string) error {
	m.addCalls = append(m.addCalls, struct{ id, address string }{id: id, address: address})
	return m.addErr
}

func (m *membershipMutatorMock) MarkLeave(id string) error {
	m.leaveCalls = append(m.leaveCalls, id)
	return m.leaveErr
}

func (m *membershipMutatorMock) MarkDead(id string) error {
	m.deadCalls = append(m.deadCalls, id)
	return m.deadErr
}

func TestCommitMembershipJoin(t *testing.T) {
	mgr := &membershipMutatorMock{}
	h := NewMembershipHandler(mgr, nil, "node-1", zap.NewNop())
	h.joinProbe = func(ctx context.Context, address string) error {
		_ = ctx
		_ = address
		return nil
	}

	ack, err := h.CommitMembership(context.Background(), &membershippb.MembershipEntry{
		NodeId:  "node-2",
		Address: "d2os-node-2:50051",
		Event:   membershippb.MembershipEvent_JOIN,
	})
	if err != nil {
		t.Fatalf("CommitMembership JOIN error: %v", err)
	}
	if !ack.Committed || ack.NodeId != "node-1" {
		t.Fatalf("unexpected ack: %+v", ack)
	}
	if len(mgr.addCalls) != 1 || mgr.addCalls[0].id != "node-2" {
		t.Fatalf("expected AddNode call for node-2, got %+v", mgr.addCalls)
	}
}

func TestCommitMembershipLeave(t *testing.T) {
	mgr := &membershipMutatorMock{}
	h := NewMembershipHandler(mgr, nil, "node-1", zap.NewNop())

	_, err := h.CommitMembership(context.Background(), &membershippb.MembershipEntry{
		NodeId: "node-2",
		Event:  membershippb.MembershipEvent_LEAVE,
	})
	if err != nil {
		t.Fatalf("CommitMembership LEAVE error: %v", err)
	}
	if len(mgr.leaveCalls) != 1 || mgr.leaveCalls[0] != "node-2" {
		t.Fatalf("expected MarkLeave call for node-2, got %+v", mgr.leaveCalls)
	}
}

func TestCommitMembershipDead(t *testing.T) {
	mgr := &membershipMutatorMock{}
	h := NewMembershipHandler(mgr, nil, "node-1", zap.NewNop())

	_, err := h.CommitMembership(context.Background(), &membershippb.MembershipEntry{
		NodeId: "node-3",
		Event:  membershippb.MembershipEvent_DEAD,
	})
	if err != nil {
		t.Fatalf("CommitMembership DEAD error: %v", err)
	}
	if len(mgr.deadCalls) != 1 || mgr.deadCalls[0] != "node-3" {
		t.Fatalf("expected MarkDead call for node-3, got %+v", mgr.deadCalls)
	}
}

func TestCommitMembershipValidation(t *testing.T) {
	mgr := &membershipMutatorMock{}
	h := NewMembershipHandler(mgr, nil, "node-1", zap.NewNop())

	_, err := h.CommitMembership(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil request, got %v", status.Code(err))
	}

	_, err = h.CommitMembership(context.Background(), &membershippb.MembershipEntry{
		Event: membershippb.MembershipEvent_JOIN,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for missing node_id, got %v", status.Code(err))
	}

	_, err = h.CommitMembership(context.Background(), &membershippb.MembershipEntry{
		NodeId: "node-2",
		Event:  membershippb.MembershipEvent_JOIN,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for missing address on JOIN, got %v", status.Code(err))
	}
}

func TestCommitMembershipManagerFailure(t *testing.T) {
	mgr := &membershipMutatorMock{deadErr: errors.New("raft propose failed")}
	h := NewMembershipHandler(mgr, nil, "node-1", zap.NewNop())

	_, err := h.CommitMembership(context.Background(), &membershippb.MembershipEntry{
		NodeId: "node-9",
		Event:  membershippb.MembershipEvent_DEAD,
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal on manager error, got %v", status.Code(err))
	}
}

func TestCommitMembershipJoinUnreachableRejected(t *testing.T) {
	mgr := &membershipMutatorMock{}
	h := NewMembershipHandler(mgr, nil, "node-1", zap.NewNop())
	h.joinProbe = func(ctx context.Context, address string) error {
		_ = ctx
		_ = address
		return errors.New("dial timeout")
	}

	_, err := h.CommitMembership(context.Background(), &membershippb.MembershipEntry{
		NodeId:  "node-99",
		Address: "d2os-node-99:50051",
		Event:   membershippb.MembershipEvent_JOIN,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for unreachable JOIN, got %v", status.Code(err))
	}
	if len(mgr.addCalls) != 0 {
		t.Fatalf("expected AddNode not to be called when JOIN is unreachable")
	}
}

func TestSendRaftValidation(t *testing.T) {
	h := NewMembershipHandler(&membershipMutatorMock{}, nil, "node-1", zap.NewNop())

	_, err := h.SendRaft(context.Background(), nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil raft envelope, got %v", status.Code(err))
	}
	_, err = h.SendRaft(context.Background(), &membershippb.RaftEnvelope{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty raft envelope, got %v", status.Code(err))
	}
}

func TestSendRaftReceiverRequired(t *testing.T) {
	h := NewMembershipHandler(&membershipMutatorMock{}, nil, "node-1", zap.NewNop())
	_, err := h.SendRaft(context.Background(), &membershippb.RaftEnvelope{Data: []byte{1}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when raft receiver is missing, got %v", status.Code(err))
	}
}

func TestSendRaftPassesPayload(t *testing.T) {
	rx := &raftReceiverMock{}
	h := NewMembershipHandler(&membershipMutatorMock{}, rx, "node-1", zap.NewNop())

	ack, err := h.SendRaft(context.Background(), &membershippb.RaftEnvelope{Data: []byte{1, 2, 3}})
	if err != nil {
		t.Fatalf("SendRaft returned error: %v", err)
	}
	if !ack.Accepted || ack.NodeId != "node-1" {
		t.Fatalf("unexpected ack: %+v", ack)
	}
	if len(rx.lastPayload) != 3 {
		t.Fatalf("expected payload of length 3, got %d", len(rx.lastPayload))
	}
}

func TestSendRaftReceiverFailure(t *testing.T) {
	rx := &raftReceiverMock{err: errors.New("step failed")}
	h := NewMembershipHandler(&membershipMutatorMock{}, rx, "node-1", zap.NewNop())
	_, err := h.SendRaft(context.Background(), &membershippb.RaftEnvelope{Data: []byte{9}})
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected Internal when raft receiver fails, got %v", status.Code(err))
	}
}
