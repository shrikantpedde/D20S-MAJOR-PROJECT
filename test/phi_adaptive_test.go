//go:build integration

package test

import (
	"crypto/rand"
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/d2os/d2os/internal/failuredetector"
)

// TestAdaptiveVsStaticFalsePositiveRate compares adaptive and static phi detectors.
func TestAdaptiveVsStaticFalsePositiveRate(t *testing.T) {
	adaptive := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8.0, SensitivityK: 1.0})
	fixed := failuredetector.New(failuredetector.Config{WindowSize: 20, BaseThreshold: 8.0, SensitivityK: 0.0})

	adaptiveFP := 0
	fixedFP := 0
	const iterations = 200

	for i := 0; i < iterations; i++ {
		adaptive.Heartbeat("peer")
		fixed.Heartbeat("peer")
		jitter := cryptoRandIntTest(101) - 50 // +/-50ms jitter
		time.Sleep(time.Duration(100+jitter) * time.Millisecond)
		if adaptive.Status("peer") != failuredetector.StatusAlive {
			adaptiveFP++
		}
		if fixed.Status("peer") != failuredetector.StatusAlive {
			fixedFP++
		}
	}

	adaptiveRate := float64(adaptiveFP) / float64(iterations)
	fixedRate := float64(fixedFP) / float64(iterations)

	t.Logf("adaptive false positive rate: %.4f (%d/%d)", adaptiveRate, adaptiveFP, iterations)
	t.Logf("fixed    false positive rate: %.4f (%d/%d)", fixedRate, fixedFP, iterations)

	if adaptiveRate >= 0.05 {
		t.Fatalf("adaptive false positive rate too high: %.3f (must be < 0.05)", adaptiveRate)
	}

	// Write results CSV for FYP report
	_ = os.MkdirAll("../benchmarks", 0o755)
	p := filepath.Join("..", "benchmarks", "phi_adaptive_results.csv")
	content := "detector,false_positive_rate,false_positives,iterations\n" +
		"adaptive," + strconv.FormatFloat(adaptiveRate, 'f', 6, 64) + "," +
		strconv.Itoa(adaptiveFP) + "," + strconv.Itoa(iterations) + "\n" +
		"fixed," + strconv.FormatFloat(fixedRate, 'f', 6, 64) + "," +
		strconv.Itoa(fixedFP) + "," + strconv.Itoa(iterations) + "\n"
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Logf("warning: could not write results CSV: %v", err)
	} else {
		t.Logf("results written to benchmarks/phi_adaptive_results.csv")
	}
}

func cryptoRandIntTest(max int) int {
	if max <= 1 {
		return 0
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	return int(binary.LittleEndian.Uint64(b[:]) % uint64(max))
}
