package raft

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	eraft "go.etcd.io/etcd/raft/v3"
	"go.etcd.io/etcd/raft/v3/raftpb"
)

// MembershipEntry is the replicated membership command payload.
type MembershipEntry struct {
	NodeID      string `json:"node_id"`
	DisplayName string `json:"display_name,omitempty"`
	Address     string `json:"address"`
	Event       string `json:"event"`
	TimestampMs int64  `json:"timestamp_ms"`
}

// ApplyFunc is invoked when a committed membership entry is applied.
type ApplyFunc func(entry MembershipEntry)

// SendFunc dispatches outbound raft messages to remote peers.
type SendFunc func(ctx context.Context, msg raftpb.Message) error

// RaftWrapper wraps etcd/raft node and storage.
type RaftWrapper struct {
	mu      sync.Mutex
	id      uint64
	rawNode eraft.Node
	storage *eraft.MemoryStorage
	applyFn ApplyFunc
	sendFn  SendFunc
	stopCh  chan struct{}
	stopped atomic.Bool
}

// New initializes an in-memory Raft node wrapper.
func New(nodeID uint64, peers []eraft.Peer, applyFn ApplyFunc) (*RaftWrapper, error) {
	if nodeID == 0 {
		return nil, errors.New("raft node id must be non-zero")
	}
	if len(peers) == 0 {
		return nil, errors.New("raft peers list must be non-empty")
	}
	storage := eraft.NewMemoryStorage()
	cfg := &eraft.Config{
		ID:              nodeID,
		ElectionTick:    10,
		HeartbeatTick:   1,
		Storage:         storage,
		MaxSizePerMsg:   1024 * 1024,
		MaxInflightMsgs: 256,
	}
	node := eraft.StartNode(cfg, peers)
	return &RaftWrapper{
		id:      nodeID,
		rawNode: node,
		storage: storage,
		applyFn: applyFn,
		stopCh:  make(chan struct{}),
	}, nil
}

// SetSendFunc sets outbound raft transport callback.
func (r *RaftWrapper) SetSendFunc(fn SendFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sendFn = fn
}

// Propose submits a membership entry to the Raft log.
func (r *RaftWrapper) Propose(entry MembershipEntry) error {
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return r.rawNode.Propose(context.Background(), payload)
}

// Run starts the Raft tick/process loop.
// It drives both the tick clock and the Ready pipeline on every iteration.
func (r *RaftWrapper) Run(ctx context.Context, tickInterval time.Duration) {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.rawNode.Tick()
		case rd := <-r.rawNode.Ready():
			// Persist hard state updates.
			if !eraft.IsEmptyHardState(rd.HardState) {
				_ = r.storage.SetHardState(rd.HardState)
			}
			// 1. Persist entries to storage
			if len(rd.Entries) > 0 {
				if err := r.storage.Append(rd.Entries); err != nil {
					continue
				}
			}

			// 2. Dispatch outbound raft messages.
			r.mu.Lock()
			send := r.sendFn
			r.mu.Unlock()
			for _, msg := range rd.Messages {
				if msg.To == 0 {
					continue
				}
				if msg.To == r.id {
					_ = r.rawNode.Step(ctx, msg)
					continue
				}
				if send != nil {
					_ = send(ctx, msg)
				}
			}

			// 3. Apply all committed entries.
			for _, ent := range rd.CommittedEntries {
				if ent.Type != raftpb.EntryNormal || len(ent.Data) == 0 {
					continue
				}
				var cmd MembershipEntry
				if err := json.Unmarshal(ent.Data, &cmd); err == nil && r.applyFn != nil {
					r.applyFn(cmd)
				}
			}

			// 4. Advance the state machine.
			r.rawNode.Advance()
		}
	}
}

// HandleRaftMessage unmarshals and steps an inbound raft message.
func (r *RaftWrapper) HandleRaftMessage(ctx context.Context, data []byte) error {
	if len(data) == 0 {
		return errors.New("empty raft message payload")
	}
	var msg raftpb.Message
	if err := msg.Unmarshal(data); err != nil {
		return err
	}
	if msg.To != 0 && msg.To != r.id {
		return errors.New("raft message addressed to different node")
	}
	return r.rawNode.Step(ctx, msg)
}

// Stop stops the Raft wrapper.
func (r *RaftWrapper) Stop() {
	if !r.stopped.CompareAndSwap(false, true) {
		return
	}
	close(r.stopCh)
	r.rawNode.Stop()
}

// Storage returns the configured Raft storage backend.
func (r *RaftWrapper) Storage() *eraft.MemoryStorage {
	return r.storage
}

// TODO(v2): Replace raft.MemoryStorage with persistent WAL - see TR-45
