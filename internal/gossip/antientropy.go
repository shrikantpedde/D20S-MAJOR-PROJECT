package gossip

import (
	"context"
	"crypto/sha1"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	gossippb "github.com/d2os/d2os/gen/gossip"
)

// StartAntiEntropy starts periodic anti-entropy reconciliation.
func (e *Engine) StartAntiEntropy(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.antiEntropyRound(ctx)
			}
		}
	}()
}

func (e *Engine) antiEntropyRound(ctx context.Context) {
	peers := e.selectPeers(1)
	if len(peers) == 0 {
		return
	}
	peer := peers[0]
	digest := e.currentDigest()

	e.mu.RLock()
	call := e.antiEntropy
	e.mu.RUnlock()

	peerCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	resp, err := call(peerCtx, peer, digest)
	if err != nil || resp == nil {
		return
	}

	peerID := peer
	if resp.NodeId != "" {
		peerID = resp.NodeId
	}
	e.detector.Heartbeat(peerID)

	if !resp.FullSyncNeeded || len(resp.States) == 0 {
		return
	}

	vector := make(map[string]uint64, len(resp.States))
	for _, st := range resp.States {
		if st == nil {
			continue
		}
		if st.Version > vector[st.NodeId] {
			vector[st.NodeId] = st.Version
		}
	}

	e.Merge(&gossippb.GossipMessage{
		NodeId:      resp.NodeId,
		States:      resp.States,
		VectorClock: vector,
	})
}

func (e *Engine) currentDigest() []byte {
	e.mu.RLock()
	builder := e.messageBuilder
	e.mu.RUnlock()
	msg := builder()
	return digestMessage(msg)
}

func digestMessage(msg *gossippb.GossipMessage) []byte {
	if msg == nil {
		h := sha1.Sum(nil)
		return h[:]
	}

	parts := make([]string, 0)

	// Stable digest over node states.
	if len(msg.States) > 0 {
		states := make([]*gossippb.NodeState, 0, len(msg.States))
		for _, st := range msg.States {
			if st != nil {
				states = append(states, st)
			}
		}
		sort.Slice(states, func(i, j int) bool { return states[i].NodeId < states[j].NodeId })
		for _, st := range states {
			parts = append(parts, fmt.Sprintf(
				"s:%s|%s|%d|%d",
				st.NodeId,
				st.Address,
				int(st.Status),
				st.Version,
			))
		}
	}

	// Stable digest over vector clock.
	if len(msg.VectorClock) > 0 {
		keys := make([]string, 0, len(msg.VectorClock))
		for k := range msg.VectorClock {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			parts = append(parts, "v:"+k+"="+strconv.FormatUint(msg.VectorClock[k], 10))
		}
	}

	sum := sha1.Sum([]byte(strings.Join(parts, ",")))
	return sum[:]
}

func (e *Engine) antiEntropyWithPeer(ctx context.Context, peer string, digest []byte) (*gossippb.AntiEntropyResponse, error) {
	conn, err := e.getConn(ctx, peer)
	if err != nil {
		return nil, err
	}
	client := gossippb.NewGossipServiceClient(conn)
	return client.AntiEntropy(ctx, &gossippb.AntiEntropyRequest{
		NodeId: e.selfID,
		Digest: digest,
	})
}
