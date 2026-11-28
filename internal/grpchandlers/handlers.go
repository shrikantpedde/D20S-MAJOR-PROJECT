package grpchandlers

import (
	"bytes"
	"context"
	"crypto/sha1"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	gossippb "github.com/d2os/d2os/gen/gossip"
	taskpb "github.com/d2os/d2os/gen/task"
	"github.com/d2os/d2os/internal/failuredetector"
	"github.com/d2os/d2os/internal/gossip"
	"github.com/d2os/d2os/internal/membership"
	"github.com/d2os/d2os/internal/taskmanager"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// GossipHandler implements gossip.GossipServiceServer.
type GossipHandler struct {
	gossippb.UnimplementedGossipServiceServer
	engine     *gossip.Engine
	membership *membership.Manager
	detector   *failuredetector.Detector
	selfID     string
	logger     *zap.Logger
	applyEntry func(membership.MembershipEntry, string)
}

// NewGossipHandler creates a new GossipHandler.
func NewGossipHandler(
	engine *gossip.Engine,
	membership *membership.Manager,
	detector *failuredetector.Detector,
	selfID string,
	logger *zap.Logger,
) *GossipHandler {
	return &GossipHandler{
		engine:     engine,
		membership: membership,
		detector:   detector,
		selfID:     selfID,
		logger:     logger,
	}
}

// SetMembershipApplyCallback routes local recovery transitions through the same
// ring and workload updates used when a Raft membership entry is committed.
func (h *GossipHandler) SetMembershipApplyCallback(apply func(membership.MembershipEntry, string)) {
	h.applyEntry = apply
}

func (h *GossipHandler) applyMembershipEntry(entry membership.MembershipEntry, source string) {
	if h.applyEntry != nil {
		h.applyEntry(entry, source)
		return
	}
	h.membership.ApplyCommit(entry)
}

// ExchangeState handles bidirectional gossip streaming.
func (h *GossipHandler) ExchangeState(stream gossippb.GossipService_ExchangeStateServer) error {
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}

		// Record heartbeat for the sending node
		if msg.NodeId != "" {
			h.detector.Heartbeat(msg.NodeId)
		}

		// Merge incoming state into local gossip engine
		h.engine.Merge(msg)

		// Apply membership updates conservatively:
		// - DEAD can be propagated by peers.
		// - ALIVE is trusted only for the direct sender to avoid stale "alive" rumors
		//   resurrecting a node that has already been marked dead.
		for _, ns := range msg.States {
			switch ns.Status {
			case gossippb.NodeStatus_ALIVE:
				if ns.NodeId == msg.NodeId {
					// An explicit LEAVE must not be undone by a stale or still-running
					// peer's next gossip packet. A later committed JOIN can re-enable it.
					if cur, ok := h.membership.GetNode(ns.NodeId); ok && cur.Left {
						continue
					}
					// If this exact peer is sending us live gossip after a transient
					// outage, allow local revival from DEAD immediately so we do not
					// keep forwarding/visibility stuck on stale dead state.
					if cur, ok := h.membership.GetNode(ns.NodeId); ok && cur.Status == failuredetector.StatusDead {
						h.logger.Info("reviving dead peer from direct live gossip",
							zap.String("node_id", ns.NodeId),
							zap.String("address", ns.Address),
						)
						entry := membership.MembershipEntry{
							NodeID:      ns.NodeId,
							Address:     ns.Address,
							Event:       "JOIN",
							TimestampMs: time.Now().UnixMilli(),
						}
						if err := h.membership.AddNode(ns.NodeId, ns.Address); err != nil {
							h.logger.Warn("recovery JOIN propose failed; applying local JOIN fallback",
								zap.String("node_id", ns.NodeId),
								zap.Error(err),
							)
							h.applyMembershipEntry(entry, "gossip-fallback")
						}
						continue
					}

					if err := h.membership.AddNode(ns.NodeId, ns.Address); err != nil {
						// Raft replication can be transiently unavailable during leader churn.
						// Fall back to local JOIN apply so recovered nodes are not stuck dead.
						h.logger.Warn("membership JOIN propose failed; applying local JOIN fallback",
							zap.String("node_id", ns.NodeId),
							zap.String("address", ns.Address),
							zap.Error(err),
						)
						h.applyMembershipEntry(membership.MembershipEntry{
							NodeID:      ns.NodeId,
							Address:     ns.Address,
							Event:       "JOIN",
							TimestampMs: time.Now().UnixMilli(),
						}, "gossip-fallback")
					}
				}
			case gossippb.NodeStatus_DEAD:
				_ = h.membership.MarkDead(ns.NodeId)
			}
		}

		// Send back our current state
		reply := h.buildGossipMessage()
		if err := stream.Send(reply); err != nil {
			return err
		}
	}
}

// AntiEntropy handles anti-entropy digest exchange.
func (h *GossipHandler) AntiEntropy(ctx context.Context, req *gossippb.AntiEntropyRequest) (*gossippb.AntiEntropyResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "nil request")
	}

	states := h.snapshotNodeStates()
	localDigest := digestNodeStates(states)
	fullSyncNeeded := !bytes.Equal(req.Digest, localDigest)

	resp := &gossippb.AntiEntropyResponse{
		NodeId:         h.selfID,
		FullSyncNeeded: fullSyncNeeded,
	}
	if fullSyncNeeded {
		resp.States = states
	}
	return resp, nil
}

func (h *GossipHandler) buildGossipMessage() *gossippb.GossipMessage {
	nodes := h.membership.AllNodes()
	states := make([]*gossippb.NodeState, 0, len(nodes))
	for _, n := range nodes {
		states = append(states, &gossippb.NodeState{
			NodeId:         n.ID,
			Address:        n.Address,
			Status:         membershipStatusToProto(n.Status),
			Version:        n.Version,
			LastSeenUnixMs: time.Now().UnixMilli(),
		})
	}
	return &gossippb.GossipMessage{
		NodeId: h.selfID,
		States: states,
	}
}

func membershipStatusToProto(s failuredetector.NodeStatus) gossippb.NodeStatus {
	switch s {
	case failuredetector.StatusSuspected:
		return gossippb.NodeStatus_SUSPECTED
	case failuredetector.StatusDead:
		return gossippb.NodeStatus_DEAD
	default:
		return gossippb.NodeStatus_ALIVE
	}
}

func (h *GossipHandler) snapshotNodeStates() []*gossippb.NodeState {
	nodes := h.membership.AllNodes()
	states := make([]*gossippb.NodeState, 0, len(nodes))
	for _, n := range nodes {
		states = append(states, &gossippb.NodeState{
			NodeId:         n.ID,
			Address:        n.Address,
			Status:         membershipStatusToProto(n.Status),
			Version:        n.Version,
			LastSeenUnixMs: time.Now().UnixMilli(),
		})
	}
	return states
}

func digestNodeStates(states []*gossippb.NodeState) []byte {
	sort.Slice(states, func(i, j int) bool { return states[i].NodeId < states[j].NodeId })
	parts := make([]string, 0, len(states))
	for _, st := range states {
		if st == nil {
			continue
		}
		parts = append(parts, "s:"+st.NodeId+"|"+st.Address+"|"+strconv.Itoa(int(st.Status))+"|"+strconv.FormatUint(st.Version, 10))
	}
	sum := sha1.Sum([]byte(strings.Join(parts, ",")))
	return sum[:]
}

// TaskHandler implements task.TaskServiceServer.
type TaskHandler struct {
	taskpb.UnimplementedTaskServiceServer
	taskMgr    *taskmanager.Manager
	membership *membership.Manager
	detector   *failuredetector.Detector
	selfID     string
	logger     *zap.Logger
	peerAddrs  []string
	replicate  TaskReplicator
}

// TaskReplicator distributes payload backups and the latest owner lease.
type TaskReplicator func(taskID string, payload []byte, ownerID string, expiresAtUnixNano int64, nonce uint64)

// NewTaskHandler creates a new TaskHandler.
func NewTaskHandler(
	taskMgr *taskmanager.Manager,
	membership *membership.Manager,
	detector *failuredetector.Detector,
	selfID string,
	logger *zap.Logger,
	peerAddrs []string,
) *TaskHandler {
	return &TaskHandler{
		taskMgr:    taskMgr,
		membership: membership,
		detector:   detector,
		selfID:     selfID,
		logger:     logger,
		peerAddrs:  peerAddrs,
	}
}

// SetTaskReplicator installs the callback used to keep task payload replicas.
func (h *TaskHandler) SetTaskReplicator(replicate TaskReplicator) {
	h.replicate = replicate
}

func (h *TaskHandler) resolveOwnerAddress(ownerID string) (string, bool) {
	// First try membership data if usable.
	if n, ok := h.membership.GetNode(ownerID); ok {
		// In your current config, address may be 0.0.0.0:50051 (not routable cross-container).
		if n.Address != "" && !strings.HasPrefix(n.Address, "0.0.0.0:") {
			return n.Address, true
		}
	}

	// Fallback: map node ID to configured peer addresses (e.g. node-3 -> d2os-node-3:50051).
	for _, p := range h.peerAddrs {
		if strings.Contains(p, ownerID) {
			return p, true
		}
	}
	return "", false
}

func (h *TaskHandler) forwardSubmit(ctx context.Context, target string, req *taskpb.Task) (*taskpb.TaskReceipt, error) {
	fwdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(
		fwdCtx,
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "forward dial %s failed: %v", target, err)
	}
	defer conn.Close()

	client := taskpb.NewTaskServiceClient(conn)
	return client.SubmitTask(fwdCtx, req)
}

// SubmitTask handles incoming task submissions.
func (h *TaskHandler) SubmitTask(ctx context.Context, req *taskpb.Task) (*taskpb.TaskReceipt, error) {
	if req == nil || req.TaskId == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id required")
	}

	lease, err := h.taskMgr.Submit(req.TaskId, req.Payload)
	if err != nil {
		if ownerID, ok := taskmanager.ExtractOwner(err); ok {
			if h.replicate != nil {
				if lease, payload, found := h.taskMgr.TaskRecord(req.TaskId); found {
					h.replicate(req.TaskId, payload, ownerID, lease.ExpiresAt.UnixNano(), lease.Nonce)
				}
			}
			if ownerID == h.selfID {
				return nil, status.Error(codes.Internal, "owner resolved to self but local submit failed")
			}
			target, found := h.resolveOwnerAddress(ownerID)
			if !found {
				return nil, status.Errorf(codes.FailedPrecondition, "owner %s found but address unknown", ownerID)
			}
			h.logger.Info("forwarding task to owner",
				zap.String("task_id", req.TaskId),
				zap.String("owner_id", ownerID),
				zap.String("target", target),
			)
			return h.forwardSubmit(ctx, target, req)
		}
		return nil, status.Errorf(codes.Internal, "submit failed: %v", err)
	}
	if h.replicate != nil {
		h.replicate(req.TaskId, req.Payload, lease.OwnerNodeID, lease.ExpiresAt.UnixNano(), lease.Nonce)
	}

	h.logger.Info("task submitted",
		zap.String("task_id", req.TaskId),
		zap.String("owner", lease.OwnerNodeID),
	)

	return &taskpb.TaskReceipt{
		TaskId:             lease.TaskID,
		NodeId:             h.selfID,
		OwnerNodeId:        lease.OwnerNodeID,
		LeaseExpiresUnixMs: lease.ExpiresAt.UnixMilli(),
		Nonce:              lease.Nonce,
	}, nil
}

// TransferTask accepts an incoming task transfer from another node.
func (h *TaskHandler) TransferTask(ctx context.Context, req *taskpb.TransferRequest) (*taskpb.TransferAck, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "nil request")
	}
	h.logger.Info("task transfer received",
		zap.String("task_id", req.TaskId),
		zap.String("from", req.FromNodeId),
	)
	return &taskpb.TransferAck{
		NodeId:   h.selfID,
		TaskId:   req.TaskId,
		Accepted: true,
	}, nil
}

// GetClusterState returns current cluster view.
func (h *TaskHandler) GetClusterState(ctx context.Context, req *taskpb.ClusterStateRequest) (*taskpb.ClusterStateResponse, error) {
	nodes := h.membership.AllNodes()
	infos := make([]*taskpb.NodeInfo, 0, len(nodes))
	for _, n := range nodes {
		statusStr := n.Status.String()
		if n.Left {
			statusStr = "left"
		} else {
			// Detector view can be fresher than membership on transient commit lag.
			// Never downgrade a committed DEAD from membership, but allow detector to
			// override stale ALIVE to SUSPECTED/DEAD for observability.
			detStatus := h.detector.Status(n.ID)
			if n.Status != failuredetector.StatusDead {
				switch detStatus {
				case failuredetector.StatusDead:
					statusStr = failuredetector.StatusDead.String()
				case failuredetector.StatusSuspected:
					statusStr = failuredetector.StatusSuspected.String()
				}
			}
		}

		phi := h.detector.Phi(n.ID)
		taskCount := int32(0)
		if n.ID == h.selfID {
			taskCount = int32(h.taskMgr.TaskCount())
		}
		infos = append(infos, &taskpb.NodeInfo{
			NodeId:    n.ID,
			Address:   n.Address,
			Status:    statusStr,
			PhiValue:  phi,
			TaskCount: taskCount,
		})
	}
	return &taskpb.ClusterStateResponse{
		NodeId: h.selfID,
		Nodes:  infos,
	}, nil
}
