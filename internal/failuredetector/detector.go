package failuredetector

import (
	"sync"
	"time"
)

// NodeStatus describes detector-level liveness state.
type NodeStatus int

const (
	// StatusAlive means regular heartbeat activity is observed.
	StatusAlive NodeStatus = iota
	// StatusSuspected means phi exceeded adaptive threshold.
	StatusSuspected
	// StatusDead means death was committed externally.
	StatusDead
)

// String returns a human-readable status label.
func (s NodeStatus) String() string {
	switch s {
	case StatusSuspected:
		return "suspected"
	case StatusDead:
		return "dead"
	default:
		return "alive"
	}
}

type peerState struct {
	window        *Window
	lastHeartbeat time.Time
	status        NodeStatus
	lastPhi       float64
}

// Config configures detector sensitivity.
type Config struct {
	WindowSize    int
	BaseThreshold float64
	SensitivityK  float64
}

// Detector tracks peer heartbeat histories and computes phi.
type Detector struct {
	mu            sync.RWMutex
	peers         map[string]*peerState
	windowSize    int
	baseThreshold float64
	sensitivityK  float64
}

func (d *Detector) threshold(ps *peerState) float64 {
	if ps == nil || ps.window == nil {
		return d.baseThreshold
	}
	mean := ps.window.Mean()
	if mean <= 0 {
		return d.baseThreshold
	}
	// Keep adaptive term dimensionless (coefficient of variation), so threshold
	// remains comparable to phi and does not explode with millisecond units.
	cv := ps.window.StdDev() / mean
	return d.baseThreshold + d.sensitivityK*cv
}

// New creates a new detector.
func New(cfg Config) *Detector {
	if cfg.WindowSize <= 0 {
		cfg.WindowSize = 20
	}
	return &Detector{
		peers:         make(map[string]*peerState),
		windowSize:    cfg.WindowSize,
		baseThreshold: cfg.BaseThreshold,
		sensitivityK:  cfg.SensitivityK,
	}
}

// Heartbeat records a heartbeat for a peer.
func (d *Detector) Heartbeat(peerID string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := time.Now()
	ps, ok := d.peers[peerID]
	if !ok {
		ps = &peerState{window: NewWindow(d.windowSize), status: StatusAlive}
		d.peers[peerID] = ps
	}
	// Only add interval after we have a previous heartbeat to measure from
	if !ps.lastHeartbeat.IsZero() {
		intervalMs := float64(now.Sub(ps.lastHeartbeat).Milliseconds())
		ps.window.Add(intervalMs)
	}
	ps.lastHeartbeat = now
	// Reinstate suspected node when heartbeat resumes
	if ps.status == StatusSuspected {
		ps.status = StatusAlive
	}
}

// Phi returns the current phi value for the peer.
func (d *Detector) Phi(peerID string) float64 {
	d.mu.RLock()
	ps, ok := d.peers[peerID]
	d.mu.RUnlock()
	if !ok || ps.lastHeartbeat.IsZero() {
		return 0
	}
	elapsedMs := float64(time.Since(ps.lastHeartbeat).Milliseconds())
	phi := ps.window.Phi(elapsedMs)
	d.mu.Lock()
	if cur, ok := d.peers[peerID]; ok {
		cur.lastPhi = phi
	}
	d.mu.Unlock()
	return phi
}

// AdaptiveThreshold computes base + k * stddev.
func (d *Detector) AdaptiveThreshold(peerID string) float64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	ps, ok := d.peers[peerID]
	if !ok {
		return d.baseThreshold
	}
	return d.threshold(ps)
}

// Status returns peer status derived from phi and threshold.
func (d *Detector) Status(peerID string) NodeStatus {
	d.mu.Lock()
	defer d.mu.Unlock()

	ps, ok := d.peers[peerID]
	if !ok {
		return StatusAlive
	}
	if ps.status == StatusDead {
		return StatusDead
	}
	phi := ps.window.Phi(float64(time.Since(ps.lastHeartbeat).Milliseconds()))
	ps.lastPhi = phi
	threshold := d.threshold(ps)
	if phi > threshold {
		ps.status = StatusSuspected
		return StatusSuspected
	}
	ps.status = StatusAlive
	return StatusAlive
}

// MarkDead force-transitions a peer to dead.
func (d *Detector) MarkDead(peerID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	ps, ok := d.peers[peerID]
	if !ok {
		ps = &peerState{window: NewWindow(d.windowSize), status: StatusDead}
		d.peers[peerID] = ps
		return
	}
	ps.status = StatusDead
}

// AllStatuses returns a snapshot of known peer states.
func (d *Detector) AllStatuses() map[string]NodeStatus {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make(map[string]NodeStatus, len(d.peers))
	for id, ps := range d.peers {
		out[id] = ps.status
	}
	return out
}
