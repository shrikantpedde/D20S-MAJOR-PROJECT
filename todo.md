# D²OS — Project TODO

> **Generated from:** Problem Statement · Product Requirements Document (PRD) · Technical Rules (TR)
> **Methodology:** One feature at a time. Complete every task in a phase before moving to the next.
> **Priority tags:** `[P0]` = must ship · `[P1]` = strongly recommended · `[P2]` = optional
> **Status tags:** `[ ]` = not started · `[~]` = in progress · `[x]` = done

---

## Phase 0 — Project Scaffold & Toolchain Setup

> Goal: A clean, compilable repository that enforces all TR rules from day one.

- [ ] `[P0]` Initialize Go module — `go mod init github.com/<you>/d2os` with Go 1.22+
- [ ] `[P0]` Create canonical directory structure as defined in TR-05 / Section 11:
  - `cmd/node/`
  - `internal/gossip/`
  - `internal/membership/`
  - `internal/failuredetector/`
  - `internal/taskmanager/`
  - `internal/raft/`
  - `internal/metrics/`
  - `pkg/hash/`
  - `proto/`
  - `gen/`
  - `config/`
  - `dashboard/`
  - `test/` + `test/scripts/`
  - `benchmarks/`
- [ ] `[P0]` Write root `Makefile` with targets: `build`, `proto`, `test`, `lint`, `coverage`, `docker-up`, `docker-down`
- [ ] `[P0]` Add `golangci-lint` config (`.golangci.yml`) enabling: `errcheck`, `gosimple`, `govet`, `staticcheck`, `unused`, `gocritic`, `misspell`, `funlen`, `gocyclo`
- [ ] `[P0]` Add `gofmt -s` pre-commit check in Makefile (`make fmt-check`)
- [ ] `[P0]` Write `config/config.schema.yaml` — canonical schema with all keys, types, and defaults:
  - `node.id`, `node.address`, `node.peers[]`
  - `gossip.interval` (default: 500ms), `gossip.fanout` (default: 3), `gossip.antientropy_interval` (default: 10s), `gossip.dedup_window` (default: 5)
  - `failure_detector.window_size` (default: 20), `failure_detector.base_threshold`, `failure_detector.sensitivity_k` (default: 1.0)
  - `hash_ring.virtual_nodes` (default: 150), `hash_ring.load_threshold` (default: 0.8)
  - `lease.ttl`, `lease.clock_skew_tolerance` (default: 500ms)
  - `raft.heartbeat_tick` (default: 1), `raft.election_timeout_ticks` (default: 10)
  - `ports.grpc` (default: 50051), `ports.metrics` (default: 9090), `ports.dashboard` (default: 8080)
  - `log.level` (default: info)
- [ ] `[P0]` Write `config/loader.go` — Viper bindings for all schema keys + env var override (`D2OS_*` prefix, TR-49)
- [ ] `[P0]` Write `cmd/node/main.go` — stub that loads config, prints node ID, and exits cleanly (just to confirm the scaffold compiles)
- [ ] `[P0]` Confirm `go build ./...` produces zero errors with `CGO_ENABLED=0`
- [ ] `[P1]` Set up GitHub repo with `.gitignore` (ignore `/gen/` binaries but **commit** generated `.pb.go`)

---

## Phase 1 — gRPC & Protocol Buffer Definitions

> Goal: All message schemas and service interfaces defined before any implementation begins.

- [ ] `[P0]` Install `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc` and add versions to `Makefile`
- [ ] `[P0]` Write `proto/gossip.proto` (proto3):
  - `message NodeState { string node_id; string address; enum Status {ALIVE, SUSPECTED, DEAD}; uint64 version; int64 last_seen_unix_ms; }`
  - `message GossipMessage { string node_id; repeated NodeState states; map<string,uint64> vector_clock; }`
  - `service GossipService { rpc ExchangeState(stream GossipMessage) returns (stream GossipMessage); rpc AntiEntropy(AntiEntropyRequest) returns (AntiEntropyResponse); }`
- [ ] `[P0]` Write `proto/task.proto` (proto3):
  - `message Task { string task_id; bytes payload; int64 ttl_seconds; }`
  - `message TaskReceipt { string task_id; string owner_node_id; int64 lease_expires_unix_ms; uint64 nonce; }`
  - `message Lease { string task_id; string owner_node_id; int64 expires_unix_ms; uint64 nonce; }`
  - `service TaskService { rpc SubmitTask(Task) returns (TaskReceipt); rpc TransferTask(TransferRequest) returns (TransferAck); rpc GetClusterState(Empty) returns (ClusterStateResponse); }`
- [ ] `[P0]` Write `proto/membership.proto` (proto3):
  - `message MembershipEntry { string node_id; string address; enum Event {JOIN, LEAVE, DEAD}; int64 timestamp_unix_ms; }`
  - `service MembershipService { rpc CommitMembership(MembershipEntry) returns (Ack); }`
- [ ] `[P0]` Add `make proto` target that runs `protoc` for all three files and outputs to `gen/`
- [ ] `[P0]` Run `make proto` — confirm `gen/` contains all `*.pb.go` and `*_grpc.pb.go` files — commit them
- [ ] `[P1]` Verify all messages include `node_id` field (TR-23)

---

## Phase 2 — Consistent Hash Ring (`pkg/hash/`)

> Goal: A standalone, fully tested hash ring before wiring it into the node.

- [ ] `[P0]` Implement `pkg/hash/ring.go`:
  - `type Ring struct` with `sync.RWMutex`, sorted virtual node slice, and `map[uint64]string` (hash → nodeID)
  - `func New(virtualNodes int) *Ring`
  - `func (r *Ring) AddNode(nodeID string, weight float64)` — adds `virtualNodes * weight` virtual entries using FNV-1a (TR-34, TR-35)
  - `func (r *Ring) RemoveNode(nodeID string)`
  - `func (r *Ring) GetOwner(taskID string) (string, error)` — returns closest clockwise node (TR-18)
  - `func (r *Ring) GetOwnerSkipOverloaded(taskID string, loadMap map[string]float64, threshold float64) (string, error)` — load-aware assignment (TR-36)
- [ ] `[P0]` Write `pkg/hash/ring_test.go`:
  - Test: deterministic assignment — same taskID always returns same node on stable ring (TR-38)
  - Test: minimal rebalancing — remove one node, verify ≤20% of tasks change owner
  - Test: even distribution — 1000 tasks across 5 nodes, σ of distribution < 15%
  - Test: load-aware skip — node above threshold is never selected
  - Test: empty ring returns error, not panic
- [ ] `[P0]` Run `go test ./pkg/hash/...` — all tests must pass
- [ ] `[P1]` Add godoc comments to all exported functions (TR-07)

---

## Phase 3 — Failure Detector (`internal/failuredetector/`)

> Goal: Standalone Phi Accrual detector with adaptive threshold, fully unit-tested.

- [ ] `[P0]` Implement `internal/failuredetector/phi.go`:
  - `type Window struct` — sliding window of last W inter-arrival intervals (configurable W, TR-29)
  - `func (w *Window) Add(intervalMs float64)` — push new sample, evict oldest if full
  - `func (w *Window) Mean() float64`
  - `func (w *Window) StdDev() float64`
  - `func (w *Window) Phi(timeSinceLastMs float64) float64` — exponential CDF: `φ = -log10(P_later(t))` (TR-30)
- [ ] `[P0]` Implement `internal/failuredetector/detector.go`:
  - `type Detector struct` — holds one `Window` per peer, last-heartbeat timestamps, adaptive threshold state
  - `func New(cfg Config) *Detector`
  - `func (d *Detector) Heartbeat(peerID string)` — records arrival, updates window
  - `func (d *Detector) Phi(peerID string) float64` — computes current φ for a peer
  - `func (d *Detector) AdaptiveThreshold(peerID string) float64` — `base + k * stddev(window)` (TR-31)
  - `func (d *Detector) Status(peerID string) NodeStatus` — returns Alive / Suspected / Dead based on φ vs threshold
- [ ] `[P0]` Implement strict state machine: `Alive → Suspected → Dead` — no direct transitions that skip states (TR-32)
- [ ] `[P0]` Write `internal/failuredetector/detector_test.go`:
  - Test: φ rises monotonically when heartbeats stop
  - Test: adaptive threshold always ≥ base_threshold (TR-31)
  - Test: no false positive under heartbeat jitter ≤ 30ms (TR-70)
  - Test: node reinstated to Alive when heartbeats resume at Suspected state
  - Test: Dead state only reachable via sustained Suspected (not single missed heartbeat)
- [ ] `[P0]` Run `go test ./internal/failuredetector/...` — all tests pass

---

## Phase 4 — Gossip Engine (`internal/gossip/`)

> Goal: Nodes can exchange membership state and converge without a central coordinator.

- [ ] `[P0]` Implement `internal/gossip/engine.go`:
  - `type Engine struct` — holds peer list, vector clock `map[string]uint64`, fanout config, dedup cache
  - `func New(cfg Config, selfID string, detector *failuredetector.Detector) *Engine`
  - `func (e *Engine) Start(ctx context.Context)` — starts gossip ticker loop (TR-09, TR-10)
  - `func (e *Engine) Stop()` — graceful shutdown via context cancel + WaitGroup (TR-09)
  - `func (e *Engine) selectPeers(n int) []string` — random selection using `crypto/rand` (TR-24)
  - `func (e *Engine) gossipRound(ctx context.Context)` — contacts fanout peers, exchanges `GossipMessage`
  - `func (e *Engine) merge(incoming *proto.GossipMessage)` — merges remote state using vector clock ordering (TR-26)
  - `func (e *Engine) isDuplicate(msgID string) bool` — dedup check with TTL cache (TR-27)
- [ ] `[P0]` Implement `internal/gossip/antientropy.go`:
  - `func (e *Engine) antiEntropyRound(ctx context.Context)` — computes Merkle digest of membership, exchanges with random peer, syncs only on mismatch (TR-28)
- [ ] `[P0]` Implement gRPC server handler — `GossipService.ExchangeState` bidirectional stream (TR-15)
- [ ] `[P0]` Wire the gossip engine to read peer list from config (initial bootstrap peers, TR-01 / FR-01)
- [ ] `[P1]` Write `internal/gossip/engine_test.go`:
  - Test: merge correctly resolves conflicts using vector clock (higher version wins)
  - Test: duplicate messages are not re-processed
  - Test: `selectPeers` never returns self; never returns duplicates
- [ ] `[P1]` Emit Prometheus counter `d2os_gossip_rounds_total` on each round (TR-56)

---

## Phase 5 — Membership Manager (`internal/membership/`)

> Goal: Authoritative node list backed by Raft consensus for critical state changes.

- [ ] `[P0]` Implement `internal/membership/manager.go`:
  - `type Manager struct` — wraps node list `map[string]NodeState` with `sync.RWMutex` (TR-08)
  - `func (m *Manager) AddNode(id, address string)` — triggers Raft commit before applying (TR-24)
  - `func (m *Manager) MarkDead(id string)` — triggers Raft commit; only after Dead transition confirmed (TR-32)
  - `func (m *Manager) GetAliveNodes() []NodeInfo`
  - `func (m *Manager) GetNode(id string) (NodeInfo, bool)`
- [ ] `[P0]` Implement `internal/raft/wrapper.go`:
  - Wrap `go.etcd.io/etcd/raft/v3` using `raft.MemoryStorage` (TR-43, TR-45)
  - `func (r *RaftWrapper) Propose(entry MembershipEntry) error` — propose a log entry
  - `func (r *RaftWrapper) Run(ctx context.Context)` — tick loop at heartbeat interval (TR-46)
  - Ensure Raft is used **only** for `NodeJoin`, `NodeLeave`, `NodeDead` entries (TR-44)
- [ ] `[P0]` Wire `Manager` to `RaftWrapper` — membership state only updates after Raft commit (FR-24)
- [ ] `[P0]` Implement graceful leave — node calls `Manager.MarkLeave(self)` on `SIGTERM` / `SIGINT` before shutdown (FR-03)
- [ ] `[P1]` Emit Prometheus gauge `d2os_node_status` per peer (TR-56)
- [ ] `[P1]` Write membership manager unit tests:
  - Test: AddNode and MarkDead only apply after mock Raft commit
  - Test: GetAliveNodes never returns nodes in Suspected or Dead state

---

## Phase 6 — Task Manager (`internal/taskmanager/`)

> Goal: Submit a task to any node; it gets assigned, leased, and executed exactly once.

- [ ] `[P0]` Implement `internal/taskmanager/manager.go`:
  - `type Manager struct` — holds `*hash.Ring`, `map[string]Lease` (in-memory, TR-42), `sync.RWMutex`
  - `func (m *Manager) Assign(taskID string) (ownerID string, err error)` — load-aware ring lookup (TR-36)
  - `func (m *Manager) CreateLease(taskID, ownerID string, ttl time.Duration) Lease` — generates nonce with `crypto/rand` (TR-39)
  - `func (m *Manager) ValidateLease(taskID string) bool` — checks ownerID == self AND `time.Now() < expiry + skewTolerance` (TR-40, TR-41)
  - `func (m *Manager) TransferTasks(deadNodeID string)` — finds all leases owned by dead node, reassigns via ring (FR-22)
- [ ] `[P0]` Implement gRPC handler `TaskService.SubmitTask`:
  - Accept task from any caller
  - If self is owner: create lease, store task, return receipt (FR-17, FR-23)
  - If another node is owner: forward via gRPC to correct owner (transparent routing)
- [ ] `[P0]` Implement gRPC handler `TaskService.TransferTask`:
  - Accept incoming task transfer from a neighbor when a dead node's tasks are redistributed
- [ ] `[P0]` Wire `TransferTasks` to be called when `membership.Manager` confirms a node as Dead (FR-22)
- [ ] `[P0]` Write `internal/taskmanager/manager_test.go`:
  - Test: same taskID always assigned to same node on stable ring
  - Test: ValidateLease returns false when `ownerID != self`
  - Test: ValidateLease returns false when lease is expired beyond skew tolerance
  - Test: ValidateLease returns true when within skew tolerance window
  - Test: TransferTasks reassigns all tasks from dead node; none remain with dead owner
- [ ] `[P1]` Emit Prometheus gauge `d2os_task_count` and counter `d2os_reassignments_total` (TR-56)

---

## Phase 7 — Node Bootstrap & gRPC Server (`cmd/node/`)

> Goal: A fully running node that can join a cluster, gossip, detect failures, and handle tasks.

- [ ] `[P0]` Wire all modules in `cmd/node/main.go`:
  - Load config via `config/loader.go`
  - Initialize: `zap.Logger` → `metrics.Registry` → `failuredetector.Detector` → `hash.Ring` → `membership.Manager` → `gossip.Engine` → `taskmanager.Manager`
  - Start gRPC server on `config.ports.grpc` with registered services: `GossipService`, `TaskService`, `MembershipService`
  - Start metrics HTTP server on `config.ports.metrics` (Prometheus `/metrics`)
  - Start gossip engine loop
  - Start Raft tick loop
  - Bootstrap: announce self to each configured peer via gossip on startup (FR-02)
  - Handle OS signals (`SIGTERM`, `SIGINT`): graceful leave → drain gossip → stop gRPC → exit (FR-03)
- [ ] `[P0]` Add gRPC interceptors for: request logging with duration (TR-17), Prometheus metric recording per RPC method (TR-17)
- [ ] `[P0]` Add TLS placeholder in gRPC server setup with comment: `// TODO(v2): TLS configuration — see TR-18` (TR-18)
- [ ] `[P0]` Manual smoke test: start 3 nodes locally, confirm gossip convergence in logs within 30s (FR-02, FR-09)

---

## Phase 8 — Docker & Infrastructure

> Goal: The entire cluster runs with one command.

- [ ] `[P0]` Write `Dockerfile` — multi-stage build (TR-59):
  - Stage 1: `FROM golang:1.22-alpine AS builder` → `CGO_ENABLED=0 go build -o /d2os ./cmd/node`
  - Stage 2: `FROM scratch` → `COPY --from=builder /d2os /d2os` → `ENTRYPOINT ["/d2os"]`
- [ ] `[P0]` Write `docker-compose.yaml` — 5 nodes (`d2os-node-1` through `d2os-node-5`) (TR-60, TR-61):
  - Shared bridge network `d2os-net`
  - Volume mount `./config/node{N}.yaml:/config.yaml` per node
  - Expose on `d2os-node-1` only: `50051:50051`, `9090:9090`, `8080:8080` (TR-62)
- [ ] `[P0]` Write 5 node config files: `config/node1.yaml` through `config/node5.yaml` (each with unique ID, address, and peers list)
- [ ] `[P0]` Add `make docker-up` and `make docker-down` targets
- [ ] `[P0]` Run `make docker-up` — verify all 5 nodes start, gossip converges, no crash loops
- [ ] `[P1]` Write `test/scripts/kill_node.sh <node-name>` — `docker stop d2os-<node-name>`
- [ ] `[P1]` Write `test/scripts/inject_delay.sh <node-name> <delay-ms>` — `tc netem delay` inside container (TR-64)
- [ ] `[P1]` Write `test/scripts/inject_loss.sh <node-name> <loss-pct>` — `tc netem loss` inside container (TR-64)
- [ ] `[P1]` Write `test/scripts/inject_partition.sh <node-a> <node-b>` — blocks traffic between two nodes (TR-64)
- [ ] `[P1]` Write `test/scripts/restore_network.sh <node-name>` — removes all tc netem rules (TR-64)

---

## Phase 9 — Observability Dashboard (`dashboard/`)

> Goal: A browser UI that shows live cluster state without any frontend framework.

- [ ] `[P0]` Implement dashboard HTTP server in `internal/metrics/dashboard.go`:
  - Serve static `dashboard/index.html` on `config.ports.dashboard`
  - Expose `/api/cluster` — returns JSON with all nodes, statuses, φ values, task counts
  - Expose `/api/events` — returns last 100 events (join/leave/failure/reassignment) as JSON array
- [ ] `[P0]` Write `dashboard/index.html` (single file, vanilla JS — TR-75 / no React):
  - **Cluster topology section**: table of all nodes showing ID, status (colored badge: green/amber/red), φ value, task count, CPU/mem utilization
  - **Hash ring visualization**: simple SVG circle with node labels at their ring positions
  - **Live event log**: scrollable table of timestamped events (node join, failure, task reassignment)
  - **Auto-refresh**: `setInterval` polling `/api/cluster` and `/api/events` every 3 seconds (FR-30)
- [ ] `[P1]` Add **φ sparklines** per node — tiny inline SVG chart showing φ value over last 30 readings
- [ ] `[P1]` Add **task distribution bar chart** — horizontal bars showing task count per node, normalized to total (FR-28)
- [ ] `[P2]` Add **manual fault injection controls** in dashboard — "Kill Node" button that calls a backend `/api/fault/kill/<nodeID>` endpoint (FR-31)
- [ ] `[P0]` Manual test: open dashboard in browser with 5-node cluster running, verify all sections populate correctly

---

## Phase 10 — Fault Injection Testing & Benchmarks

> Goal: Empirical evidence that the system meets its stated performance targets.

- [ ] `[P0]` Write integration test `test/fault_single_node_test.go` (build tag: `integration`):
  - Start 5-node in-process cluster
  - Kill node-3 via `docker stop`
  - Measure time from failure to task reassignment (target: ≤1 second, NFR 5.1)
  - Assert zero duplicate executions
- [ ] `[P0]` Write integration test `test/fault_multi_node_test.go`:
  - Kill nodes 3 and 4 simultaneously
  - Verify cluster remains operational (node-1, 2, 5 continue processing tasks)
  - Verify all orphaned tasks are reassigned
- [ ] `[P0]` Write integration test `test/fault_partition_test.go`:
  - Use `inject_partition.sh` to isolate node-3
  - Verify remaining nodes converge on removing node-3 from ring
  - Verify network restore re-integrates node-3 (via Raft membership commit)
- [ ] `[P0]` Write `test/phi_adaptive_test.go`:
  - Compare false positive rate: static threshold vs. adaptive threshold under 50ms simulated jitter
  - Export results to `benchmarks/phi_adaptive_results.csv`
  - Assert adaptive mode produces <5% false positive rate (NFR 5.1)
- [ ] `[P1]` Write `benchmarks/baseline_comparison.go`:
  - Run identical workload (1000 tasks, 10% node failure rate) against D²OS and Redis-based centralized queue
  - Collect: throughput (tasks/sec), reassignment latency (p50/p95/p99), CPU overhead per node
  - Output `benchmarks/results.csv` with per-run data (FR-35)
- [ ] `[P0]` Run the full fault injection suite: `go test -tags=integration ./test/...`
- [ ] `[P1]` Generate a `benchmarks/README.md` summarizing results with tables — this feeds directly into the FYP report

---

## Phase 11 — Code Quality & Final Polish

> Goal: All TR rules verified, coverage met, documentation complete.

- [ ] `[P0]` Run `make lint` — zero golangci-lint violations (TR-72)
- [ ] `[P0]` Run `make fmt-check` — zero gofmt diffs (TR-73)
- [ ] `[P0]` Run `make coverage` — confirm ≥70% statement coverage on `internal/` packages (TR-71)
- [ ] `[P0]` Audit every goroutine launch — confirm each has a documented exit via context or WaitGroup (TR-09)
- [ ] `[P0]` Audit every error return — confirm none are silently ignored (TR-11)
- [ ] `[P0]` Confirm zero uses of `math/rand` for peer selection — must be `crypto/rand` only (TR-24)
- [ ] `[P0]` Confirm zero hardcoded addresses, thresholds, or ports in source files (TR-47)
- [ ] `[P0]` Confirm `panic()` appears only in `init()` functions (TR-12)
- [ ] `[P1]` Add godoc comments to all remaining exported identifiers (TR-07)
- [ ] `[P1]` Write `README.md` at project root:
  - Project description (1 paragraph)
  - Quick start: `make docker-up`
  - How to submit a task (grpcurl example)
  - How to run fault injection tests
  - Link to `config/config.schema.yaml` for all config options
  - Architecture diagram (text/ASCII is fine)
- [ ] `[P1]` Cross-reference each implemented module against PRD functional requirements FR-01 through FR-35 — mark any unimplemented requirements
- [ ] `[P2]` Record a 5-minute demo video: cluster startup → task submission → node kill → live dashboard showing auto-recovery

---

## Current Verified Problems

> These are implementation gaps confirmed from the current codebase and should be tracked as active work items.

### Distributed Backend

- [ ] `[P0]` Implement real inter-node gossip RPC in `internal/gossip/engine.go` â€” `gossipRound()` currently increments local state and calls `detector.Heartbeat(peer)` locally, but does not exchange `GossipMessage` payloads with peers
- [x] `[P0]` Complete anti-entropy reconciliation â€” digest generation exists, but full digest exchange and mismatch-triggered state sync are still TODO
- [ ] `[P0]` Replace per-node single-member Raft setup with a real shared membership-consensus group â€” each node currently starts Raft with only itself as a peer, so every node elects itself leader instead of participating in one scoped cluster-wide membership log
- [ ] `[P0]` Populate the consistent-hash ring with all live cluster nodes, not only `self` â€” `cmd/node/main.go` currently adds only `cfg.Node.ID` to the ring at startup
- [ ] `[P0]` Implement transparent task forwarding/proxying for non-owner submissions in both gRPC and HTTP paths â€” current handlers return an error when the receiving node is not the owner instead of routing to the correct node
- [x] `[P0]` Wire confirmed dead-node membership changes to actual task reassignment flow so failure detection, membership state, and task redistribution are connected end-to-end
- [ ] `[P1]` Register and implement `MembershipService` end-to-end if it remains part of the final design â€” proto exists, but the service is not currently registered in `cmd/node/main.go`

### Dashboard and API

- [ ] `[P1]` Improve `/api/cluster` aggregation robustness â€” current handler fans out to peer dashboard endpoints and merges responses, but if peer fetches fail or time out it falls back to self-only view
- [ ] `[P1]` Fix hash-ring visualization to use actual `ring_position` values â€” backend already computes `ring_position`, but `dashboard/index.html` still spaces nodes evenly by array index
- [ ] `[P1]` Expose meaningful live phi/status in dashboard cluster rows â€” current aggregated self-views report `PhiValue: 0` and `Status: "alive"` for each node, which masks detector state for peers
- [ ] `[P1]` Add a dashboard task-submission form/card â€” backend `POST /api/tasks` endpoint exists, but the frontend has no submission UI
- [ ] `[P1]` Expose clearer per-node task ownership/count data in cluster aggregation â€” the current view relies on each node's local self-report and does not yet provide a fully reconciled cluster-wide task map

### Metrics, Testing, and Validation

- [ ] `[P1]` Drive Prometheus metrics from real runtime events instead of partial placeholders â€” collectors exist, but several metrics are not fully updated from real gossip, membership, and reassignment activity
- [ ] `[P1]` Add tests for `internal/apihandler`, `internal/grpchandlers`, `internal/metrics`, and `internal/eventstore` â€” these packages currently have no direct unit tests
- [ ] `[P1]` Finish `test/fault_partition_test.go` and strengthen integration tests so they verify actual PRD outcomes instead of mostly smoke-test behavior
- [ ] `[P1]` Complete benchmark implementation in `benchmarks/baseline_comparison.go` â€” the benchmark scaffold exists, but the actual workload/comparison logic is still placeholder code

### Notes

- [x] `[verified]` `handler.go` already fans out to peer `/api/cluster` endpoints and aggregates results; the older diagnosis that cluster view uses only `membership.AllNodes()` is outdated
- [x] `[verified]` `NodeView` already includes `ring_position`; the remaining ring bug is in the frontend rendering logic
- [x] `[verified]` backend `POST /api/tasks` already exists; the missing part is the dashboard form and non-owner request proxying

---

## Backlog (Post-FYP / Future Enhancements)

> These are explicitly out of scope for v1.0 but should be noted for future work in the FYP report.

- [ ] `[future]` TLS mutual authentication between nodes (TR-18 placeholder)
- [ ] `[future]` Node authentication and gossip message signing (Problem Statement §2.8)
- [ ] `[future]` Persistent Raft WAL storage — replace `raft.MemoryStorage` (TR-45)
- [ ] `[future]` Persistent task state — survive full cluster restart
- [ ] `[future]` Rolling upgrade support — nodes on different versions interoperating
- [ ] `[future]` Wide-area network deployment with adaptive gossip interval based on RTT
- [ ] `[future]` Multi-dimensional resource scheduling (CPU + memory + custom metrics)
- [ ] `[future]` gRPC-Web or REST gateway for task submission from browser clients

---

## Quick Reference — Rule to Task Mapping

| Tech Rule                          | Implemented In Phase |
| ---------------------------------- | -------------------- |
| TR-01 (Go 1.22+)                   | Phase 0              |
| TR-05 (Directory layout)           | Phase 0              |
| TR-08 (No global state)            | Phase 2, 3, 4, 5, 6  |
| TR-09 (Goroutine tracking)         | Phase 4, 7           |
| TR-10 (Context propagation)        | Phase 4, 7           |
| TR-14 (gRPC only)                  | Phase 1, 7           |
| TR-15 (Bidirectional streaming)    | Phase 4              |
| TR-24 (crypto/rand peer selection) | Phase 4              |
| TR-26 (Vector timestamps)          | Phase 4              |
| TR-29–31 (Phi Accrual + adaptive)  | Phase 3              |
| TR-32 (State machine)              | Phase 3, 5           |
| TR-34 (FNV-1a hash)                | Phase 2              |
| TR-36 (Load-aware weight formula)  | Phase 2, 6           |
| TR-39–41 (Lease + clock skew)      | Phase 6              |
| TR-43–45 (Raft / MemoryStorage)    | Phase 5              |
| TR-51–54 (Zap logging)             | Phase 7              |
| TR-55–57 (Prometheus metrics)      | Phase 4, 5, 6, 7     |
| TR-58–60 (Docker multi-stage)      | Phase 8              |
| TR-63–65 (Fault injection scripts) | Phase 8              |
| TR-66–71 (Testing + coverage)      | Phases 2–6, 10       |
| TR-72–73 (Lint + fmt)              | Phase 11             |

---

## Progress Tracker

| Phase   | Description                  | Status | Tasks Done |
| ------- | ---------------------------- | ------ | ---------- |
| 0       | Scaffold & Toolchain         | `[ ]`  | 0 / 9      |
| 1       | gRPC & Proto Definitions     | `[ ]`  | 0 / 6      |
| 2       | Consistent Hash Ring         | `[ ]`  | 0 / 4      |
| 3       | Failure Detector             | `[ ]`  | 0 / 5      |
| 4       | Gossip Engine                | `[ ]`  | 0 / 6      |
| 5       | Membership Manager           | `[ ]`  | 0 / 6      |
| 6       | Task Manager                 | `[ ]`  | 0 / 6      |
| 7       | Node Bootstrap & gRPC Server | `[ ]`  | 0 / 4      |
| 8       | Docker & Infrastructure      | `[ ]`  | 0 / 10     |
| 9       | Observability Dashboard      | `[ ]`  | 0 / 6      |
| 10      | Fault Injection & Benchmarks | `[ ]`  | 0 / 6      |
| 11      | Code Quality & Polish        | `[ ]`  | 0 / 12     |
| Backlog | Future Enhancements          | `[ ]`  | 0 / 8      |

---

_Generated by analyzing: Problem Statement v1.0 · PRD v1.0 · Technical Rules v1.0_

need to complete

1. Real gossip communication between nodes
   make gossipRound() perform real gRPC exchange with peers
   send and receive GossipMessage
   merge remote state properly [DONE]

2. Full anti-entropy synchronization
   after normal gossip works, add digest exchange and full-state sync on mismatch
   this helps convergence and recovery from missed gossip [DONE]

3. Dead-node-triggered task reassignment wiring
   once node communication and failure information are real, connect membership/dead detection to task transfer
   this gives you actual self-healing behavior
   [~] Wiring is implemented and runtime behavior is visible. Remaining work: keep one explicit repeatable proof test that captures reassignment completion when a dead node owns tasks.

4. Transparent task forwarding
   once ownership and membership views are meaningful, implement forwarding when a non-owner receives SubmitTask [Done]

5. Membership service completion
   wire the membership RPC path fully if you still want it in the final design
   this is important, but not as foundational as real gossip [Done]

6. Metrics updates from actual runtime events
   after the core behavior is real, wire metrics to gossip rounds, phi changes, dead-node events, reassignments, task counts [Done]

7. Stronger backend tests for handler-level behavior
   after the behavior is more complete, add tests for apihandler, grpchandlers, metrics, and eventstore
   [DONE]

8. Real multi-node scoped Raft membership consensus
   this is the hardest one
   I would not do it first unless your supervisor specifically wants Raft before everything else
   get real gossip and the distributed flow working first, then replace the current one-node-per-node Raft setup with actual multi-node membership consensus
   [DONE]

Make backend strict (recommended)
Right now JOIN is accepted without checking reachability. Add a connectivity check before accepting JOIN:
In CommitMembership for JOIN, do a short gRPC dial to req.address (e.g. 500ms timeout, WithBlock).
If dial fails, return FailedPrecondition and do not commit JOIN.
Add tests for:
unreachable address -> JOIN rejected
reachable address -> JOIN accepted
[DONE]

Stronger proof for Step 3 (dead-node reassignment): capture explicit runtime evidence where dead node owned tasks and reassignment completion is logged/verified. [Done]

Raft hardening/validation (Problem 8 finalization): test restart/rejoin, leader failover, duplicate JOIN/LEAVE handling, and network partition behavior.
:
This is not yet fully implemented. While the recent fixes improved raft transport (e.g., non-blocking sends, shorter timeouts), the broader validation suite for restart/rejoin, leader failover, duplicate handling, and partition behavior is still pending. The current raft setup is single-node per node (not multi-node consensus), and no dedicated tests exist for these scenarios. This would require additional integration tests and possibly replacing the current raft configuration

API/dashboard consistency work: /api/cluster should represent dead/unreachable nodes in a consistent way (currently aggregated view can hide stopped nodes).
:
This is still outstanding. The /api/cluster endpoint aggregates views from peers, but it can hide stopped/unreachable nodes (falling back to self-only views on failures). The dashboard reflects this inconsistency, showing masked states (e.g., PhiValue: 0 for peers). No changes have been made to ensure consistent representation of dead/unreachable nodes across the aggregated view.

Full fault-injection integration tests (fault_partition_test.go etc.) and benchmark completion (baseline_comparison.go) from todo.md.
These are not complete. The fault_partition_test.go exists but is placeholder/incomplete (it doesn't fully verify PRD outcomes or network partition recovery). Benchmarks in baseline_comparison.go are scaffolded but lack actual workload/comparison logic. The integration test suite hasn't been expanded to cover all fault scenarios, and no results have been generated for phi_adaptive_results.csv or full benchmarks.

=== RUN TestMultiNodeFailure
fault_multi_node_test.go:21: submitting 20 tasks...
fault_multi_node_test.go:39: cluster before kills: 5 nodes
fault_multi_node_test.go:42: killing d2os-node-3 and d2os-node-4 simultaneously...
fault_multi_node_test.go:49: both nodes stopped
fault_multi_node_test.go:52: waiting 5 seconds for failure detection...
fault_multi_node_test.go:60: cluster after kills: 5 nodes
fault_multi_node_test.go:62: node node-1 status=alive phi=0.00 tasks=0
fault_multi_node_test.go:62: node node-4 status=suspected phi=8.67 tasks=0
fault_multi_node_test.go:62: node node-5 status=alive phi=0.29 tasks=0
fault_multi_node_test.go:62: node node-2 status=alive phi=0.14 tasks=0
fault_multi_node_test.go:62: node node-3 status=suspected phi=10.80 tasks=0
fault_multi_node_test.go:75: cluster operational with 3 alive nodes after 2-node failure
fault_multi_node_test.go:84: post-failure task submission: rpc error: code = Unavailable desc = forward dial d2os-node-3:50051 failed: context deadline exceeded (expected if node-1 is not owner)
fault_multi_node_test.go:90: restarting killed nodes...
--- PASS: TestMultiNodeFailure (14.97s)
=== RUN TestNetworkPartition
fault_partition_test.go:10: TODO: implement
--- SKIP: TestNetworkPartition (0.00s)
=== RUN TestDeadNodeReassignmentIsExplicitlyLogged
fault_reassignment_proof_test.go:84: node-3 remained non-dead within timeout (snapshot=node-4=alive node-5=alive node-2=alive node-3=suspected node-1=alive ); forcing DEAD commit for deterministic reassignment proof
fault_reassignment_proof_test.go:86: failed to force DEAD commit for node-3: all forced DEAD commit attempts failed (last error: rpc error: code = DeadlineExceeded desc = context deadline exceeded)
--- FAIL: TestDeadNodeReassignmentIsExplicitlyLogged (126.60s)
=== RUN TestAdaptiveVsStaticFalsePositiveRate
phi_adaptive_test.go:42: adaptive false positive rate: 0.0000 (0/200)
phi_adaptive_test.go:43: fixed false positive rate: 0.0000 (0/200)
phi_adaptive_test.go:60: results written to benchmarks/phi_adaptive_results.csv
--- PASS: TestAdaptiveVsStaticFalsePositiveRate (21.32s)
FAIL
FAIL github.com/d2os/d2os/test 163.166s
FAIL
PS C:\Users\USER\Desktop\only\Final year project\d2os> # 3) Run partition test explicitly (must PASS)

> > go test -tags=integration ./test -run TestFaultPartition -v
> >
> > testing: warning: no tests to run
> > PASS
> > ok github.com/d2os/d2os/test 0.629s [no tests to run]
