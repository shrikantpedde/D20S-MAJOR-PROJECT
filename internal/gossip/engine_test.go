package gossip

import (
	"context"
	"testing"

	gossippb "github.com/d2os/d2os/gen/gossip"
	"github.com/d2os/d2os/internal/failuredetector"
)

func TestMergeVectorClockHigherVersionWins(t *testing.T) {
	e := NewEngine(Config{}, "node-1", failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1}))
	e.vector["node-2"] = 1
	e.Merge(&gossippb.GossipMessage{VectorClock: map[string]uint64{"node-2": 5}})
	if e.vector["node-2"] != 5 {
		t.Fatalf("expected version 5, got %d", e.vector["node-2"])
	}
}

func TestDedupSuppressesRebroadcast(t *testing.T) {
	e := NewEngine(Config{DedupWindow: 5}, "node-1", failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1}))
	e.round = 10
	if e.isDuplicate("m-1") {
		t.Fatal("first message must not be duplicate")
	}
	e.round = 12
	if !e.isDuplicate("m-1") {
		t.Fatal("expected duplicate within dedup window")
	}
}

func TestSelectPeersNeverReturnsSelf(t *testing.T) {
	e := NewEngine(Config{}, "self", failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1}))
	e.UpdatePeers([]string{"self", "a", "b", "c"})
	for _, p := range e.selectPeers(3) {
		if p == "self" {
			t.Fatal("self selected")
		}
	}
}

func TestSelectPeersNoDuplicates(t *testing.T) {
	e := NewEngine(Config{}, "self", failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1}))
	e.UpdatePeers([]string{"a", "b", "c", "d", "e"})
	selected := e.selectPeers(5)
	seen := map[string]struct{}{}
	for _, p := range selected {
		if _, ok := seen[p]; ok {
			t.Fatal("duplicate peer selected")
		}
		seen[p] = struct{}{}
	}
}

func TestGossipRoundExchangesAndMerges(t *testing.T) {
	e := NewEngine(Config{Fanout: 1}, "node-1", failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1}))
	e.UpdatePeers([]string{"d2os-node-2:50051"})
	e.SetMessageBuilder(func() *gossippb.GossipMessage {
		return &gossippb.GossipMessage{
			NodeId:      "node-1",
			VectorClock: map[string]uint64{"node-1": 3},
		}
	})
	e.SetExchangeFunc(func(ctx context.Context, peer string, msg *gossippb.GossipMessage) (*gossippb.GossipMessage, error) {
		if peer != "d2os-node-2:50051" {
			t.Fatalf("unexpected peer target %q", peer)
		}
		return &gossippb.GossipMessage{
			NodeId:      "node-2",
			VectorClock: map[string]uint64{"node-2": 7},
		}, nil
	})

	e.gossipRound(context.Background())

	if got := e.VectorClockSnapshot()["node-2"]; got != 7 {
		t.Fatalf("expected merged vector for node-2=7, got %d", got)
	}

	// Heartbeats should be recorded against logical node ID, not transport address.
	statuses := e.detector.AllStatuses()
	if _, ok := statuses["node-2"]; !ok {
		t.Fatal("expected detector heartbeat keyed by node-2")
	}
	if _, ok := statuses["d2os-node-2:50051"]; ok {
		t.Fatal("unexpected detector heartbeat keyed by peer address")
	}
}

func TestGossipRoundPeerFailureDoesNotPanic(t *testing.T) {
	e := NewEngine(Config{Fanout: 1}, "node-1", failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1}))
	e.UpdatePeers([]string{"node-2"})
	e.SetExchangeFunc(func(ctx context.Context, peer string, msg *gossippb.GossipMessage) (*gossippb.GossipMessage, error) {
		return nil, context.DeadlineExceeded
	})

	e.gossipRound(context.Background()) // should not panic/fail
}

func TestRoundObserverCalledOncePerRound(t *testing.T) {
	e := NewEngine(Config{Fanout: 0}, "node-1", failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8, SensitivityK: 1}))
	called := 0
	e.SetRoundObserver(func() { called++ })

	e.gossipRound(context.Background())
	e.gossipRound(context.Background())

	if called != 2 {
		t.Fatalf("expected round observer called twice, got %d", called)
	}
}
