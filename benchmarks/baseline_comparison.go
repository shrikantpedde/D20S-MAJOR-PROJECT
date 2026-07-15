//go:build benchmark

package benchmarks

import (
	"encoding/csv"
	"os"
	"strconv"
	"testing"
	"time"
)

// BenchmarkD2OS benchmarks D2OS task submission throughput and latency.
func BenchmarkD2OS(b *testing.B) {
	runBenchmark(b, "d2os")
}

// BenchmarkRedisBaseline benchmarks a Redis-style baseline for comparison.
func BenchmarkRedisBaseline(b *testing.B) {
	runBenchmark(b, "redis")
}

func runBenchmark(b *testing.B, name string) {
	start := time.Now()
	latencies := make([]time.Duration, 0, 1000)
	for i := 0; i < 1000; i++ {
		opStart := time.Now()
		// TODO: implement actual submission flow.
		latencies = append(latencies, time.Since(opStart))
	}
	elapsed := time.Since(start)
	throughput := 1000.0 / elapsed.Seconds()
	p99 := percentile(latencies, 99)
	writeResult(name, throughput, p99)
}

func percentile(values []time.Duration, p int) time.Duration {
	if len(values) == 0 {
		return 0
	}
	idx := (len(values) - 1) * p / 100
	return values[idx]
}

func writeResult(name string, throughput float64, p99 time.Duration) {
	f, err := os.OpenFile("benchmarks/results.csv", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{name, strconv.FormatFloat(throughput, 'f', 2, 64), p99.String()})
	w.Flush()
}
