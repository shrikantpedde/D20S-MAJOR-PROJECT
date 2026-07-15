# Benchmarking D2OS

## Purpose
Compare D2OS orchestration performance against a baseline implementation under identical task-submission workloads.

## How to Run
1. Build with benchmark tag support.
2. Run benchmarks with: `go test -tags=benchmark -bench=. ./benchmarks/...`
3. Inspect output CSV at `benchmarks/results.csv`.

## Metrics Collected
- Throughput (tasks/sec)
- p99 latency

## Results Table

| System | Throughput (tasks/sec) | p99 latency |
|--------|-------------------------|-------------|
|        |                         |             |

## Interpretation Notes
Use repeated runs and report medians to reduce noise from local environment jitter.
