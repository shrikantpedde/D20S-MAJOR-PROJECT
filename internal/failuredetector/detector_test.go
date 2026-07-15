package failuredetector

import (
	"crypto/rand"
	"encoding/binary"
	"math"
	"testing"
	"time"
)

func TestPhiRisesWhenHeartbeatStops(t *testing.T) {
	d := New(Config{WindowSize: 20, BaseThreshold: 8.0, SensitivityK: 1.0})
	for i := 0; i < 20; i++ {
		d.Heartbeat("peer-1")
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	if d.Phi("peer-1") <= d.baseThreshold {
		t.Fatalf("expected phi to exceed base threshold, got %.2f", d.Phi("peer-1"))
	}
}

func TestAdaptiveThresholdAlwaysAboveBase(t *testing.T) {
	d := New(Config{WindowSize: 20, BaseThreshold: 8.0, SensitivityK: 1.0})
	for i := 0; i < 100; i++ {
		w := NewWindow(20)
		for j := 0; j < 20; j++ {
			w.Add(float64(50 + cryptoRandInt(200)))
		}
		d.mu.Lock()
		d.peers["peer"] = &peerState{window: w}
		d.mu.Unlock()
		if d.AdaptiveThreshold("peer") < d.baseThreshold {
			t.Fatal("adaptive threshold dropped below base")
		}
	}
}

func TestNoFalsePositiveUnderJitter(t *testing.T) {
	d := New(Config{WindowSize: 20, BaseThreshold: 8.0, SensitivityK: 1.0})
	falsePositives := 0
	// 200 iterations × ~100ms = ~20 seconds — acceptable for unit test
	for i := 0; i < 200; i++ {
		jitter := cryptoRandInt(61) - 30
		d.Heartbeat("peer-jitter")
		time.Sleep(time.Duration(100+jitter) * time.Millisecond)
		if d.Status("peer-jitter") != StatusAlive {
			falsePositives++
		}
	}
	rate := float64(falsePositives) / 200.0
	if rate >= 0.05 {
		t.Fatalf("false positive rate too high: %.3f", rate)
	}
}

func TestReinstatement(t *testing.T) {
	d := New(Config{WindowSize: 20, BaseThreshold: 1.0, SensitivityK: 0.0})
	for i := 0; i < 20; i++ {
		d.Heartbeat("peer-1")
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(1 * time.Second)
	if d.Status("peer-1") != StatusSuspected {
		t.Fatalf("expected suspected status, got %d", d.Status("peer-1"))
	}
	d.Heartbeat("peer-1")
	if d.Status("peer-1") != StatusAlive {
		t.Fatal("expected reinstatement to alive after heartbeat")
	}
}

func TestDeadOnlyViaMarkDead(t *testing.T) {
	d := New(Config{WindowSize: 20, BaseThreshold: 1.0, SensitivityK: 0.0})
	for i := 0; i < 20; i++ {
		d.Heartbeat("peer-1")
		time.Sleep(25 * time.Millisecond)
	}
	time.Sleep(1 * time.Second)
	if d.Status("peer-1") != StatusSuspected {
		t.Fatalf("expected suspected status, got %d", d.Status("peer-1"))
	}
	if d.Status("peer-1") == StatusDead {
		t.Fatal("unexpected dead transition without MarkDead")
	}
	d.MarkDead("peer-1")
	if d.Status("peer-1") != StatusDead {
		t.Fatal("expected dead after explicit MarkDead")
	}
}

func cryptoRandInt(max int) int {
	if max <= 1 {
		return 0
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	v := binary.LittleEndian.Uint64(b[:])
	return int(math.Mod(float64(v), float64(max)))
}
