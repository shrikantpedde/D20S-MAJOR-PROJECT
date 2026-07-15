package gossip

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"sync"
	"time"

	gossippb "github.com/d2os/d2os/gen/gossip"
	"github.com/d2os/d2os/internal/failuredetector"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// MessageBuilder builds the outgoing gossip payload for each round.
type MessageBuilder func() *gossippb.GossipMessage

type exchangeFunc func(ctx context.Context, peer string, msg *gossippb.GossipMessage) (*gossippb.GossipMessage, error)

type antiEntropyFunc func(ctx context.Context, peer string, digest []byte) (*gossippb.AntiEntropyResponse, error)

// Config configures gossip rounds and dedup behavior.
type Config struct {
	Interval    time.Duration
	Fanout      int
	DedupWindow int
}

// Engine coordinates gossip dissemination and merge logic.
type Engine struct {
	cfg      Config
	selfID   string
	peers    []string
	vector   map[string]uint64
	dedup    map[string]int
	round    int
	detector *failuredetector.Detector
	conns    map[string]*grpc.ClientConn

	messageBuilder MessageBuilder
	exchange       exchangeFunc
	antiEntropy    antiEntropyFunc
	roundObserver  func()

	mu     sync.RWMutex
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewEngine creates a new gossip engine.
func NewEngine(cfg Config, selfID string, detector *failuredetector.Detector) *Engine {
	if cfg.Interval <= 0 {
		cfg.Interval = 500 * time.Millisecond
	}
	if cfg.Fanout <= 0 {
		cfg.Fanout = 3
	}
	if cfg.DedupWindow <= 0 {
		cfg.DedupWindow = 5
	}
	e := &Engine{
		cfg:      cfg,
		selfID:   selfID,
		peers:    make([]string, 0),
		vector:   map[string]uint64{selfID: 0},
		dedup:    make(map[string]int),
		detector: detector,
		conns:    make(map[string]*grpc.ClientConn),
	}
	e.messageBuilder = e.defaultMessageBuilder
	e.exchange = e.exchangeWithPeer
	e.antiEntropy = e.antiEntropyWithPeer
	return e
}

func (e *Engine) defaultMessageBuilder() *gossippb.GossipMessage {
	return &gossippb.GossipMessage{
		NodeId:      e.selfID,
		VectorClock: e.VectorClockSnapshot(),
		States:      nil,
	}
}

func (e *Engine) SetMessageBuilder(builder MessageBuilder) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if builder == nil {
		e.messageBuilder = e.defaultMessageBuilder
		return
	}
	e.messageBuilder = builder
}

// test hook
func (e *Engine) SetExchangeFunc(fn exchangeFunc) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if fn == nil {
		e.exchange = e.exchangeWithPeer
		return
	}
	e.exchange = fn
}

func (e *Engine) SetAntiEntropyFunc(fn antiEntropyFunc) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if fn == nil {
		e.antiEntropy = e.antiEntropyWithPeer
		return
	}
	e.antiEntropy = fn
}

// SetRoundObserver sets a callback invoked once per gossip round execution.
func (e *Engine) SetRoundObserver(fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.roundObserver = fn
}

func (e *Engine) VectorClockSnapshot() map[string]uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make(map[string]uint64, len(e.vector))
	for k, v := range e.vector {
		out[k] = v
	}
	return out
}

// Start launches periodic gossip rounds.
func (e *Engine) Start(ctx context.Context) {
	e.mu.Lock()
	if e.cancel != nil {
		e.mu.Unlock()
		return
	}
	e.ctx, e.cancel = context.WithCancel(ctx)
	e.mu.Unlock()

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(e.cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-e.ctx.Done():
				return
			case <-ticker.C:
				e.gossipRound(e.ctx)
			}
		}
	}()
}

// Stop stops background gossip workers.
func (e *Engine) Stop() {
	e.mu.Lock()
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
	e.mu.Unlock()

	e.wg.Wait()

	e.mu.Lock()
	for peer, conn := range e.conns {
		_ = conn.Close()
		delete(e.conns, peer)
	}
	e.mu.Unlock()
}

// UpdatePeers updates the peer list.
func (e *Engine) UpdatePeers(peers []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.peers = append([]string(nil), peers...)
}

// selectPeers selects up to n unique peers excluding self.
func (e *Engine) selectPeers(n int) []string {
	e.mu.RLock()
	pool := make([]string, 0, len(e.peers))
	for _, p := range e.peers {
		if p != e.selfID {
			pool = append(pool, p)
		}
	}
	e.mu.RUnlock()

	for i := len(pool) - 1; i > 0; i-- {
		j := cryptoRandIndex(i + 1)
		pool[i], pool[j] = pool[j], pool[i]
	}
	if n > len(pool) {
		n = len(pool)
	}
	return pool[:n]
}

// gossipRound runs one gossip dissemination round.
func (e *Engine) gossipRound(ctx context.Context) {
	e.mu.Lock()
	e.round++
	e.vector[e.selfID]++
	builder := e.messageBuilder
	exchange := e.exchange
	roundObserver := e.roundObserver
	e.mu.Unlock()

	if roundObserver != nil {
		roundObserver()
	}

	msg := builder()
	peers := e.selectPeers(e.cfg.Fanout)

	for _, peer := range peers {
		peerCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := exchange(peerCtx, peer, msg)
		cancel()
		if err != nil {
			continue
		}
		peerID := peer
		if resp != nil && resp.NodeId != "" {
			peerID = resp.NodeId
		}
		e.detector.Heartbeat(peerID)
		e.Merge(resp)
	}
}

func (e *Engine) getConn(ctx context.Context, peer string) (*grpc.ClientConn, error) {
	e.mu.RLock()
	if conn, ok := e.conns[peer]; ok {
		e.mu.RUnlock()
		return conn, nil
	}
	e.mu.RUnlock()

	conn, err := grpc.DialContext(
		ctx,
		peer,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, err
	}

	e.mu.Lock()
	if existing, ok := e.conns[peer]; ok {
		e.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	e.conns[peer] = conn
	e.mu.Unlock()
	return conn, nil
}

func (e *Engine) exchangeWithPeer(ctx context.Context, peer string, msg *gossippb.GossipMessage) (*gossippb.GossipMessage, error) {
	conn, err := e.getConn(ctx, peer)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", peer, err)
	}
	client := gossippb.NewGossipServiceClient(conn)
	stream, err := client.ExchangeState(ctx)
	if err != nil {
		return nil, fmt.Errorf("open stream %s: %w", peer, err)
	}
	if err := stream.Send(msg); err != nil {
		return nil, fmt.Errorf("send %s: %w", peer, err)
	}
	resp, err := stream.Recv()
	if err != nil {
		return nil, fmt.Errorf("recv %s: %w", peer, err)
	}
	_ = stream.CloseSend()
	return resp, nil
}

// Merge merges a remote gossip message into local state.
func (e *Engine) Merge(msg *gossippb.GossipMessage) {
	if msg == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	// If vector clock is missing, derive a minimal one from node states.
	if len(msg.VectorClock) == 0 && len(msg.States) > 0 {
		for _, st := range msg.States {
			if st == nil {
				continue
			}
			if cur := e.vector[st.NodeId]; st.Version > cur {
				e.vector[st.NodeId] = st.Version
			}
		}
	}

	for nodeID, version := range msg.VectorClock {
		if cur := e.vector[nodeID]; version > cur {
			e.vector[nodeID] = version
		}
	}
}

// isDuplicate checks if a message was seen in dedup window.
func (e *Engine) isDuplicate(msgID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if last, ok := e.dedup[msgID]; ok && e.round-last <= e.cfg.DedupWindow {
		return true
	}
	e.dedup[msgID] = e.round
	return false
}

func cryptoRandIndex(max int) int {
	if max <= 1 {
		return 0
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	return int(binary.LittleEndian.Uint64(b[:]) % uint64(max))
}
