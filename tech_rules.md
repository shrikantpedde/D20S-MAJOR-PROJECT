# D²OS — Technical Rules & Stack Definition

> **Document Type:** Technical Rules (TR)
> **Version:** 1.0 — Initial Baseline
> **Project:** D²OS — Final Year Project
> **Primary Language:** Go (Golang) 1.22+
> **Applies To:** All modules, services, tooling, and infrastructure in the project
> **Enforcement:** Mandatory for `P0` rules · Strongly recommended for `P1` rules

---

## Table of Contents

1. [Purpose and Scope](#1-purpose-and-scope)
2. [Technology Stack Overview](#2-technology-stack-overview)
3. [Programming Language Rules — Go](#3-programming-language-rules--go)
   - 3.1 [Version and Toolchain](#31-version-and-toolchain)
   - 3.2 [Code Structure and Packages](#32-code-structure-and-packages)
   - 3.3 [Error Handling](#33-error-handling)
4. [Communication Rules — gRPC and Protocol Buffers](#4-communication-rules--grpc-and-protocol-buffers)
   - 4.1 [gRPC](#41-grpc)
   - 4.2 [Protocol Buffers](#42-protocol-buffers)
5. [Distributed Protocol Rules](#5-distributed-protocol-rules)
   - 5.1 [Gossip Protocol](#51-gossip-protocol)
   - 5.2 [Failure Detection — Phi Accrual](#52-failure-detection--phi-accrual)
   - 5.3 [Consistent Hashing and Task Assignment](#53-consistent-hashing-and-task-assignment)
   - 5.4 [Lease Management](#54-lease-management)
   - 5.5 [Raft Consensus Layer](#55-raft-consensus-layer)
6. [Configuration Rules](#6-configuration-rules)
7. [Logging and Observability Rules](#7-logging-and-observability-rules)
   - 7.1 [Logging (Zap)](#71-logging-zap)
   - 7.2 [Metrics (Prometheus)](#72-metrics-prometheus)
8. [Infrastructure and Deployment Rules](#8-infrastructure-and-deployment-rules)
   - 8.1 [Docker and Docker Compose](#81-docker-and-docker-compose)
   - 8.2 [Fault Injection (tc netem)](#82-fault-injection-tc-netem)
9. [Testing Rules](#9-testing-rules)
10. [Code Quality and Linting Rules](#10-code-quality-and-linting-rules)
11. [Directory Structure Reference](#11-directory-structure-reference)
12. [Forbidden Technologies](#12-forbidden-technologies)
13. [Rule Priority Summary](#13-rule-priority-summary)

---

## 1. Purpose and Scope

This document defines the **authoritative technical rules, technology stack, and implementation standards** for the D²OS project. Every tool, library, framework, protocol, and platform used in this project must be justified against these rules. Any deviation requires explicit documentation of the reason and an approved alternative.

These rules serve three purposes:

1. **Consistency** — any module can be read and modified by any contributor
2. **Constraint** — technology choices are bounded to those appropriate for the project's goals (edge environments, resource efficiency, Go ecosystem)
3. **Traceability** — the project examiner can verify that implementation decisions are principled and deliberate

> **Scope:** These rules apply to all code, configuration, infrastructure, test tooling, and documentation assets produced as part of the D²OS Final Year Project.

---

## 2. Technology Stack Overview

| Layer | Technology | Version / Spec | Role in D²OS |
|-------|------------|----------------|--------------|
| Core Language | Go (Golang) | 1.22 or later | All node logic, protocols, APIs |
| RPC Framework | gRPC | `google.golang.org/grpc` v1.6x | Inter-node communication |
| Serialization | Protocol Buffers | `protoc` 3.x / proto3 syntax | Message schema for all gRPC calls |
| Consensus | Raft (etcd/raft) | `go.etcd.io/etcd/raft/v3` | Membership metadata consensus |
| Configuration | YAML + Viper | `github.com/spf13/viper` v1.x | Externalized node config |
| Logging | Zap (Uber) | `go.uber.org/zap` v1.x | Structured JSON log output |
| Metrics | Prometheus client | `github.com/prometheus/client_golang` | `/metrics` HTTP endpoint |
| Containerization | Docker + Compose | Docker Engine 24+, Compose v2 | Node simulation & deployment |
| Fault Injection | tc netem (Linux) | iproute2 (Linux kernel) | Network delay, loss, partition |
| Testing | Go testing + testify | `github.com/stretchr/testify` v1.x | Unit & integration tests |
| Dashboard (UI) | HTML / Vanilla JS | No framework; served by `net/http` | Observability web interface |
| Version Control | Git + GitHub | Git 2.x | Source control, CI |
| Build System | GNU Make + `go build` | Makefile | Build, test, lint targets |
| Linting | golangci-lint | v1.57+ | Code quality enforcement |
| Optional / Debug | Redis | 7.x (Docker image) | State inspection during dev only |

---

## 3. Programming Language Rules — Go

### 3.1 Version and Toolchain

| ID | Rule | Priority |
|----|------|----------|
| **TR-01** | The project must use Go 1.22 or later. The `go.mod` file must declare the minimum version explicitly | `P0` |
| **TR-02** | All dependency versions must be pinned in `go.mod` and `go.sum`. Running `go mod tidy` must produce no changes on a clean checkout | `P0` |
| **TR-03** | The project must compile with `go build ./...` producing zero warnings or errors. CGO must be disabled (`CGO_ENABLED=0`) for portable static binaries | `P0` |
| **TR-04** | Cross-compilation targets: `linux/amd64` and `linux/arm64` must both produce working binaries to ensure edge device compatibility | `P1` |

### 3.2 Code Structure and Packages

| ID | Rule | Priority |
|----|------|----------|
| **TR-05** | The project must follow standard Go project layout: `cmd/` for entry points, `internal/` for private packages, `pkg/` for exported packages, `proto/` for `.proto` files, `config/` for config schema | `P0` |
| **TR-06** | Each core module (`gossip`, `failure_detector`, `task_manager`, `hash_ring`, `raft_membership`) must be in its own package under `internal/`. No circular imports between packages | `P0` |
| **TR-07** | Every exported function, type, and constant must have a godoc comment beginning with the identifier name. Private non-trivial functions must also be commented | `P1` |
| **TR-08** | No global mutable state. All shared state must be encapsulated in a struct with explicit locking (`sync.RWMutex` or `sync.Mutex`). Mutexes must be embedded, never passed by value | `P0` |
| **TR-09** | All goroutines must be tracked with a `sync.WaitGroup` or context cancellation. No goroutine may be launched without a documented exit condition | `P0` |
| **TR-10** | Context propagation is mandatory: every function that performs I/O, makes gRPC calls, or sleeps must accept a `context.Context` as its first parameter | `P0` |

### 3.3 Error Handling

| ID | Rule | Priority |
|----|------|----------|
| **TR-11** | Errors must never be silently ignored. Every error return must either be returned up the call stack, wrapped with `fmt.Errorf("context: %w", err)`, or explicitly logged with a justification comment | `P0` |
| **TR-12** | `panic()` is forbidden in production code paths. Use it only in `init()` functions for truly unrecoverable startup failures (e.g., missing required config), and document why | `P0` |
| **TR-13** | Custom error types must be used for errors that callers need to programmatically distinguish (e.g., `ErrNodeNotFound`, `ErrLeaseExpired`). Sentinel errors are acceptable for simple cases | `P1` |

---

## 4. Communication Rules — gRPC and Protocol Buffers

### 4.1 gRPC

| ID | Rule | Priority |
|----|------|----------|
| **TR-14** | All inter-node communication must use gRPC. Raw TCP, HTTP REST, or UDP sockets are **forbidden** for internal node-to-node messaging | `P0` |
| **TR-15** | Gossip state exchange must use gRPC bidirectional streaming (`stream GossipMessage`) to reduce connection setup overhead on frequent exchanges | `P0` |
| **TR-16** | All gRPC calls must include a deadline via `context.WithTimeout()`. Default timeout: **2 seconds** for gossip, **5 seconds** for task transfer RPC calls | `P0` |
| **TR-17** | gRPC interceptors must be used for: (a) request logging with duration, (b) Prometheus metric recording per RPC method. No ad-hoc logging inside individual RPC handlers | `P1` |
| **TR-18** | TLS is not required in v1.0 (trusted network assumption). The codebase must include a commented placeholder for TLS configuration: `// TODO(v2): TLS configuration — see TR-18` | `P1` |

### 4.2 Protocol Buffers

| ID | Rule | Priority |
|----|------|----------|
| **TR-19** | All `.proto` files must use `proto3` syntax. The `proto2` syntax is **forbidden** | `P0` |
| **TR-20** | All `.proto` files must live in the `proto/` directory and be organized by service: `proto/gossip.proto`, `proto/task.proto`, `proto/membership.proto` | `P0` |
| **TR-21** | Generated Go code (`*.pb.go`, `*_grpc.pb.go`) must be committed to the repository in a `gen/` directory. The generation command must be documented in the Makefile as `make proto` | `P0` |
| **TR-22** | Message field names must use `snake_case` in `.proto` files. Generated Go structs will use `PascalCase` automatically. Never rename generated structs in application code | `P1` |
| **TR-23** | All proto messages must include a `string node_id` field so that every message is traceable to its origin node for debugging | `P1` |

---

## 5. Distributed Protocol Rules

### 5.1 Gossip Protocol

| ID | Rule | Priority |
|----|------|----------|
| **TR-24** | Each gossip round must contact exactly `fanout` peers, selected using a cryptographically random shuffle (`crypto/rand`). `math/rand` must **not** be used for peer selection | `P0` |
| **TR-25** | The gossip interval, fanout count, and anti-entropy interval must all be read from configuration. Hardcoded values are forbidden. Defaults: `interval=500ms`, `fanout=3`, `anti-entropy=10s` | `P0` |
| **TR-26** | Gossip state must use vector timestamps (`map[nodeID]uint64`) for causal ordering. Wall clock timestamps must not be used for causality determination | `P0` |
| **TR-27** | Gossip messages must be deduplicated using a receive cache (TTL-bounded). A node must not rebroadcast a message it has already seen within the last N gossip rounds (configurable, default: 5) | `P1` |
| **TR-28** | Anti-entropy sync must exchange a Merkle digest of the full membership state, not the full state itself. Full state is exchanged only when digests differ | `P1` |

### 5.2 Failure Detection — Phi Accrual

| ID | Rule | Priority |
|----|------|----------|
| **TR-29** | The Phi Accrual detector must maintain a sliding window of the last W heartbeat inter-arrival intervals per peer (configurable W, default: 20). Older samples must be evicted | `P0` |
| **TR-30** | The φ value must be computed using the exponential distribution CDF: `φ = -log10(P_later(t))`, where `t` is time since last heartbeat and `P_later` uses the running mean and variance from the window | `P0` |
| **TR-31** | The adaptive threshold must be computed as: `threshold = base_threshold + k × stddev(window)`, where `k` is a configurable sensitivity multiplier (default: 1.0) | `P0` |
| **TR-32** | Node state transitions must follow the strict state machine: `Alive → Suspected → Dead`. A Dead node can only return to Alive via a confirmed Raft membership commit, not by receiving a single gossip message | `P0` |
| **TR-33** | All φ values and state transitions must be emitted as Prometheus gauges and counters respectively, accessible on the `/metrics` endpoint | `P1` |

```
State Machine:
                 φ > threshold             φ sustained > threshold
   [ Alive ] ─────────────────► [ Suspected ] ────────────────────► [ Dead ]
      ▲                              │
      └──────── heartbeat ───────────┘
                resumed
```

### 5.3 Consistent Hashing and Task Assignment

| ID | Rule | Priority |
|----|------|----------|
| **TR-34** | The hash ring must use **FNV-1a** (`hash/fnv`) as the hash function for consistent, deterministic, and fast task placement. SHA-256 must not be used (computational overhead without benefit) | `P0` |
| **TR-35** | Each physical node must be replicated as V virtual nodes on the ring (configurable V, default: 150) to achieve uniform distribution | `P0` |
| **TR-36** | Node weight for load-aware assignment must be derived from: `weight = 1.0 - (cpu_util × 0.6 + mem_util × 0.4)`. Nodes with `weight ≤ 0.2` (i.e., >80% combined load) must be skipped | `P0` |
| **TR-37** | The hash ring data structure must be protected by a `sync.RWMutex`. Ring reads (task lookup) use `RLock()`; ring writes (node join/leave) use `Lock()` | `P0` |
| **TR-38** | Task assignment must be idempotent: calling `Assign(taskID)` multiple times on a stable ring must always return the same node. This property must be verified by a unit test | `P0` |

### 5.4 Lease Management

| ID | Rule | Priority |
|----|------|----------|
| **TR-39** | Every task must carry a lease struct: `{ TaskID string, OwnerNodeID string, ExpiresAt time.Time, Nonce uint64 }`. The Nonce must be a random `uint64` generated at lease creation to prevent replay | `P0` |
| **TR-40** | A node must check both conditions before executing a task: (a) `OwnerNodeID == self.NodeID`, and (b) `time.Now() < ExpiresAt + skew_tolerance`. Both must be true; either failure must abort execution | `P0` |
| **TR-41** | Clock skew tolerance must be read from configuration (default: 500ms). It must never be hardcoded. It must be applied as a signed offset: expiry is **extended** by `+skew_tolerance` to avoid premature rejection | `P0` |
| **TR-42** | Leases must not be stored in any external database in v1.0. They are in-memory only. On node restart, all leases are considered expired and must be re-acquired via the normal assignment flow | `P0` |

### 5.5 Raft Consensus Layer

| ID | Rule | Priority |
|----|------|----------|
| **TR-43** | The Raft library must be `go.etcd.io/etcd/raft/v3`. Custom Raft implementations are **forbidden** for this project | `P0` |
| **TR-44** | Raft must only be used for cluster membership log entries: `NodeJoin`, `NodeLeave`, `NodeDead`. Task state must **never** be written to the Raft log | `P0` |
| **TR-45** | The Raft storage backend must use an in-memory `raft.MemoryStorage` in v1.0. Persistent WAL storage is a future enhancement and must be documented as such | `P0` |
| **TR-46** | Raft heartbeat and election timeout must be configurable. Recommended defaults: `heartbeat tick = 1 (500ms)`, `election timeout = 10 ticks (5s)` | `P1` |

---

## 6. Configuration Rules

| ID | Rule | Priority |
|----|------|----------|
| **TR-47** | All configuration must be read from a single YAML file (`config.yaml`) using the Viper library. No configuration may be hardcoded in source files | `P0` |
| **TR-48** | Every configuration key must have a documented default value in the config schema. A node started with an empty `config.yaml` must run with sensible defaults | `P0` |
| **TR-49** | Environment variables must override config file values using the prefix `D2OS_`. Example: `D2OS_GOSSIP_INTERVAL=200ms` overrides `gossip.interval` in `config.yaml` | `P1` |
| **TR-50** | Sensitive values (future: TLS keys, auth tokens) must never appear in `config.yaml`. They must be injected via environment variables or mounted secrets | `P1` |

> **Config schema location:** The canonical `config.yaml` schema with all keys, types, defaults, and descriptions must be maintained at `config/config.schema.yaml` and kept in sync with the Viper bindings in `config/loader.go`.

### Canonical Config Keys Reference

```yaml
node:
  id: ""                          # required — unique node identifier
  address: ""                     # required — host:port this node listens on
  peers: []                       # list of known peer addresses for bootstrap

gossip:
  interval: 500ms
  fanout: 3
  antientropy_interval: 10s
  dedup_window: 5                 # rounds

failure_detector:
  window_size: 20                 # heartbeat samples per window
  base_threshold: 8.0
  sensitivity_k: 1.0

hash_ring:
  virtual_nodes: 150
  load_threshold: 0.8             # nodes above this weight are skipped

lease:
  ttl: 30s
  clock_skew_tolerance: 500ms

raft:
  heartbeat_tick: 1
  election_timeout_ticks: 10

ports:
  grpc: 50051
  metrics: 9090
  dashboard: 8080

log:
  level: info                     # debug | info | warn | error
```

---

## 7. Logging and Observability Rules

### 7.1 Logging (Zap)

| ID | Rule | Priority |
|----|------|----------|
| **TR-51** | All logging must use `go.uber.org/zap` in structured JSON mode (`zap.NewProduction()`). `fmt.Println`, `fmt.Printf`, and `log.Printf` are **forbidden** in production code | `P0` |
| **TR-52** | Every log entry must include the fields: `node_id`, `component` (e.g., `gossip`, `failure_detector`), and `event`. These must be added to the logger at construction time using `zap.String()` | `P0` |
| **TR-53** | Log levels: `Debug` for per-round gossip details · `Info` for state transitions and task events · `Warn` for suspected nodes and degraded conditions · `Error` for failed gRPC calls and critical failures | `P1` |
| **TR-54** | The log level must be configurable at runtime via the `D2OS_LOG_LEVEL` environment variable without requiring a restart (Zap's `AtomicLevel`) | `P1` |

### 7.2 Metrics (Prometheus)

| ID | Rule | Priority |
|----|------|----------|
| **TR-55** | Every node must expose a Prometheus `/metrics` endpoint on a configurable port (default: **9090**, separate from the dashboard port 8080) | `P0` |
| **TR-56** | Required metrics (must all be implemented): | `P0` |
| **TR-57** | All metric names must use the `d2os_` prefix and `snake_case`. Labels must use `node_id` and `peer_id` where applicable. No metric may be registered without a help string | `P1` |

#### Required Metrics (TR-56)

| Metric Name | Type | Labels | Description |
|-------------|------|--------|-------------|
| `d2os_phi_value` | Gauge | `node_id`, `peer_id` | Current φ suspicion value per peer |
| `d2os_node_status` | Gauge | `node_id`, `peer_id` | `0`=alive, `1`=suspected, `2`=dead |
| `d2os_task_count` | Gauge | `node_id` | Number of tasks currently owned by this node |
| `d2os_gossip_rounds_total` | Counter | `node_id` | Total gossip rounds executed |
| `d2os_reassignments_total` | Counter | `node_id` | Total task reassignments triggered by failures |

---

## 8. Infrastructure and Deployment Rules

### 8.1 Docker and Docker Compose

| ID | Rule | Priority |
|----|------|----------|
| **TR-58** | Each D²OS node must run in its own Docker container based on a minimal base image: `scratch` or `distroless/static`. Alpine is acceptable if needed | `P0` |
| **TR-59** | The `Dockerfile` must use a **multi-stage build**: stage 1 compiles the binary (`golang:1.22-alpine` builder), stage 2 copies only the binary into the final image | `P0` |
| **TR-60** | `docker-compose.yaml` must define a cluster of at least 5 nodes with explicit service names (`node1`–`node5`), a shared bridge network (`d2os-net`), and volume mounts for `config.yaml` per node | `P0` |
| **TR-61** | Node container names must follow the pattern `d2os-node-{N}`. This enables `tc netem` commands and `docker stop`/`pause` scripts to target nodes by predictable name | `P1` |
| **TR-62** | The `docker-compose.yaml` must expose only on `node1` (primary observation node): gRPC port `50051`, metrics port `9090`, dashboard port `8080`. All other ports must be internal only | `P1` |

#### Dockerfile Template

```dockerfile
# Stage 1 — Build
FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /d2os ./cmd/node

# Stage 2 — Final image
FROM scratch
COPY --from=builder /d2os /d2os
ENTRYPOINT ["/d2os"]
```

### 8.2 Fault Injection (tc netem)

| ID | Rule | Priority |
|----|------|----------|
| **TR-63** | All fault injection must be performed via `tc netem` inside the target container or via `docker stop`/`pause` commands. No fault injection logic must be embedded in production Go code | `P0` |
| **TR-64** | The test harness must provide reusable shell scripts for each fault type, each accepting the target node name as argument | `P0` |
| **TR-65** | Every fault injection test run must be logged with: test name, fault type, fault parameters, start time, and the full metrics snapshot before and after the fault | `P0` |

#### Required Fault Injection Scripts (TR-64)

| Script | Fault Simulated | Example Usage |
|--------|-----------------|---------------|
| `inject_delay.sh <node> <ms>` | Network link delay | `./inject_delay.sh node-3 50` |
| `inject_loss.sh <node> <pct>` | Packet loss percentage | `./inject_loss.sh node-3 10` |
| `inject_partition.sh <nodeA> <nodeB>` | Bidirectional network partition | `./inject_partition.sh node-3 node-4` |
| `restore_network.sh <node>` | Remove all tc netem rules | `./restore_network.sh node-3` |
| `kill_node.sh <node>` | Hard node crash | `./kill_node.sh node-3` |

---

## 9. Testing Rules

| ID | Rule | Priority |
|----|------|----------|
| **TR-66** | Every package under `internal/` must have a corresponding `_test.go` file. Packages with zero test coverage are not permitted to be merged | `P0` |
| **TR-67** | Unit tests must not make real network calls. All gRPC dependencies must be mocked using interface substitution. Use `grpc.ClientConnInterface`, not concrete `*grpc.ClientConn` | `P0` |
| **TR-68** | Integration tests (tests that spin up multiple in-process nodes) must be in a top-level `test/` directory and tagged with `//go:build integration`. They must not run on `go test ./...` without the tag | `P1` |
| **TR-69** | The consistent hash ring must be tested for: (a) deterministic assignment, (b) minimal rebalancing on single-node removal (≤20% of tasks moved), (c) even distribution (σ < 15% across nodes) | `P0` |
| **TR-70** | The failure detector must be tested with synthetic heartbeat streams to verify: (a) φ rises monotonically when heartbeats stop, (b) adaptive threshold is always ≥ `base_threshold`, (c) no false positive under jitter ≤ 30ms | `P0` |
| **TR-71** | Minimum test coverage target: **70% statement coverage** on `internal/` packages, measured with `go test -cover`. Coverage report must be generated as part of `make test` | `P1` |

### Test Categories Reference

| Category | Location | Build Tag | Run Command |
|----------|----------|-----------|-------------|
| Unit tests | `internal/<pkg>/*_test.go` | *(none)* | `go test ./internal/...` |
| Integration tests | `test/*_test.go` | `integration` | `go test -tags=integration ./test/...` |
| Benchmarks | `benchmarks/*.go` | `benchmark` | `go test -tags=benchmark -bench=. ./benchmarks/...` |

---

## 10. Code Quality and Linting Rules

| ID | Rule | Priority |
|----|------|----------|
| **TR-72** | `golangci-lint` must run on every commit via `make lint`. Enabled linters: `errcheck`, `gosimple`, `govet`, `staticcheck`, `unused`, `gocritic`, `misspell`, `funlen`, `gocyclo` | `P0` |
| **TR-73** | All Go source files must be formatted with `gofmt -s`. A file that produces any diff on `gofmt -s` must not be committed. Enforce via `make fmt-check` | `P0` |
| **TR-74** | Function length must not exceed **60 lines** of code. Functions longer than 60 lines must be refactored. Enforced by the `funlen` golangci-lint rule | `P1` |
| **TR-75** | Cyclomatic complexity must not exceed **15** per function, enforced by `gocyclo` linter. Complex decision trees should be extracted into lookup tables or switch statements | `P1` |

---

## 11. Directory Structure Reference

```
d2os/
├── cmd/
│   └── node/
│       └── main.go                  # Entry point — config load, module init, gRPC server
│
├── internal/
│   ├── gossip/                      # Gossip engine: peer selection, exchange, anti-entropy
│   ├── membership/                  # Membership manager: node list, Raft integration
│   ├── failuredetector/             # Phi Accrual: window tracking, adaptive threshold
│   ├── taskmanager/                 # Hash ring, task assignment, lease management
│   ├── raft/                        # Raft wrapper: membership log, MemoryStorage, tick loop
│   └── metrics/                     # Prometheus metric definitions and registration helpers
│
├── pkg/
│   └── hash/                        # Exported consistent hash ring (usable independently)
│
├── proto/
│   ├── gossip.proto                 # GossipService + GossipMessage definitions
│   ├── task.proto                   # TaskService + Task + Lease definitions
│   └── membership.proto             # MembershipService + MembershipEntry definitions
│
├── gen/                             # Generated *.pb.go and *_grpc.pb.go — DO NOT edit manually
│
├── config/
│   ├── config.schema.yaml           # Canonical config schema with all keys and defaults
│   └── loader.go                    # Viper bindings for config.schema.yaml
│
├── dashboard/
│   └── index.html                   # Single-file observability UI (vanilla JS)
│
├── test/
│   ├── fault_single_node_test.go    # Integration: single node failure + recovery
│   ├── fault_multi_node_test.go     # Integration: multi-node failure
│   ├── fault_partition_test.go      # Integration: network partition scenario
│   ├── phi_adaptive_test.go         # Adaptive vs. static threshold comparison
│   └── scripts/
│       ├── inject_delay.sh
│       ├── inject_loss.sh
│       ├── inject_partition.sh
│       ├── restore_network.sh
│       └── kill_node.sh
│
├── benchmarks/
│   ├── baseline_comparison.go       # D²OS vs. Redis baseline benchmark
│   ├── results.csv                  # Output — auto-generated, committed after runs
│   └── README.md                    # Benchmark summary for FYP report
│
├── config/
│   ├── node1.yaml                   # Per-node config files for Docker Compose
│   ├── node2.yaml
│   ├── node3.yaml
│   ├── node4.yaml
│   └── node5.yaml
│
├── Dockerfile                       # Multi-stage build (TR-59)
├── docker-compose.yaml              # 5-node cluster definition (TR-60)
├── Makefile                         # Targets: build, proto, test, lint, coverage, docker-up/down
├── go.mod                           # Module definition — Go 1.22+
├── go.sum                           # Pinned dependency hashes
└── README.md                        # Project overview, quickstart, architecture
```

---

## 12. Forbidden Technologies

The following technologies are **explicitly prohibited** in D²OS. Their use requires written justification and supervisor approval.

| Forbidden Technology | Reason | Acceptable Alternative |
|----------------------|--------|----------------------|
| Kubernetes / Nomad / Mesos | Centralized orchestration — defeats project purpose | D²OS itself |
| Apache Zookeeper / etcd (as KV store) | External coordination service — reintroduces central dependency | In-memory Raft layer (internal) |
| Kafka / RabbitMQ / NATS | Message broker as task queue = centralized point | gRPC task submission API |
| Python / Node.js (core logic) | Not appropriate for low-latency systems code | Go for all core modules |
| REST/HTTP for inter-node messages | Higher overhead than gRPC; no streaming | gRPC (TR-14) |
| ORM / SQL database (task state) | Persistent storage is out of scope in v1.0 | In-memory structs with mutex |
| React / Vue / Angular (dashboard) | Adds dependency weight to a monitoring-only UI | Vanilla HTML/JS (`net/http` served) |
| `math/rand` for peer selection | Predictable seed = non-random gossip patterns | `crypto/rand` (TR-24) |

---

## 13. Rule Priority Summary

| Priority | Meaning | Rule Count | Enforcement Method |
|----------|---------|------------|-------------------|
| `P0` — Mandatory | Non-negotiable. Violation blocks code review and merge | **47** | Makefile / CI / code review |
| `P1` — Strongly Recommended | Deviations must be documented with a clear justification comment | **28** | Code review |

### Full Rule Index

| Range | Section |
|-------|---------|
| TR-01 – TR-04 | Go version and toolchain |
| TR-05 – TR-10 | Code structure, packages, concurrency |
| TR-11 – TR-13 | Error handling |
| TR-14 – TR-18 | gRPC rules |
| TR-19 – TR-23 | Protocol Buffer rules |
| TR-24 – TR-28 | Gossip protocol rules |
| TR-29 – TR-33 | Phi Accrual failure detection rules |
| TR-34 – TR-38 | Consistent hashing and task assignment rules |
| TR-39 – TR-42 | Lease management rules |
| TR-43 – TR-46 | Raft consensus rules |
| TR-47 – TR-50 | Configuration rules |
| TR-51 – TR-54 | Logging rules (Zap) |
| TR-55 – TR-57 | Metrics rules (Prometheus) |
| TR-58 – TR-62 | Docker and Compose rules |
| TR-63 – TR-65 | Fault injection rules |
| TR-66 – TR-71 | Testing rules |
| TR-72 – TR-75 | Code quality and linting rules |

---

*D²OS Technical Rules v1.0 — Final Year Project*
