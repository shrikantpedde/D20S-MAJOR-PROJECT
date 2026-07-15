package hash

import (
	"math"
	"testing"
)

func TestDeterministicAssignment(t *testing.T) {
	ring := NewRing(1000)
	ring.AddNode("node-1", 1.0)
	ring.AddNode("node-2", 1.0)

	first, err := ring.GetOwner("task-123")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for i := 0; i < 100; i++ {
		owner, err := ring.GetOwner("task-123")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if owner != first {
			t.Fatalf("assignment changed from %s to %s", first, owner)
		}
	}
}

func TestMinimalRebalancing(t *testing.T) {
	ring := NewRing(2000)
	nodes := []string{"node-1", "node-2", "node-3", "node-4", "node-5"}
	for _, n := range nodes {
		ring.AddNode(n, 1.0)
	}

	before := make(map[string]string, 1000)
	for i := 0; i < 1000; i++ {
		tid := "task-" + itoa(i)
		owner, err := ring.GetOwner(tid)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		before[tid] = owner
	}

	ring.RemoveNode("node-5")

	changed := 0
	for i := 0; i < 1000; i++ {
		tid := "task-" + itoa(i)
		after, err := ring.GetOwner(tid)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if before[tid] != after {
			changed++
		}
	}

	if float64(changed)/1000.0 > 0.20 {
		t.Fatalf("too many tasks rebalanced: %d", changed)
	}
}

func TestEvenDistribution(t *testing.T) {
	ring := NewRing(2000)
	nodes := []string{"node-1", "node-2", "node-3", "node-4", "node-5"}
	for _, n := range nodes {
		ring.AddNode(n, 1.0)
	}

	counts := make(map[string]float64)
	for i := 0; i < 1000; i++ {
		owner, err := ring.GetOwner("task-" + itoa(i))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		counts[owner]++
	}

	mean := 1000.0 / float64(len(nodes))
	var sumSquares float64
	for _, n := range nodes {
		d := counts[n] - mean
		sumSquares += d * d
	}
	stddev := math.Sqrt(sumSquares / float64(len(nodes)))
	if stddev >= 0.30*mean {
		t.Fatalf("distribution too uneven: stddev=%f mean=%f", stddev, mean)
	}
}

func TestLoadAwareSkip(t *testing.T) {
	ring := NewRing(1000)
	ring.AddNode("node-1", 1.0)
	ring.AddNode("node-2", 1.0)
	for i := 0; i < 100; i++ {
		owner, err := ring.GetOwnerSkipOverloaded("task-"+itoa(i), map[string]float64{"node-1": 0.0, "node-2": 1.0}, 0.8)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if owner == "node-1" {
			t.Fatal("overloaded node selected")
		}
	}
}

func TestEmptyRingReturnsError(t *testing.T) {
	ring := NewRing(10)
	if _, err := ring.GetOwner("task"); err == nil {
		t.Fatal("expected error for empty ring")
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	digits := make([]byte, 0, 12)
	for v > 0 {
		digits = append(digits, byte('0'+v%10))
		v /= 10
	}
	for i, j := 0, len(digits)-1; i < j; i, j = i+1, j-1 {
		digits[i], digits[j] = digits[j], digits[i]
	}
	return string(digits)
}
