# D2OS Failure Detection Debug Context

## 1. What We Are Solving

We are solving a core **distributed liveness and self-healing correctness** problem in your D2OS backend:

- When a node actually fails (example: `d2os-node-3` is stopped), the cluster should not keep showing it as `alive`.
- The system should transition node state through the intended flow:
  - `alive` -> `suspected` -> `dead`
- After confirmed `dead`, the rest of the backend flow should remain consistent:
  - membership state should reflect failure
  - task ownership/routing should avoid dead node
  - dashboard / API should show truthful cluster health

This is a P0-level behavior because it directly affects correctness of failure handling, reassignment, and trust in observability.

---

## 2. Exact Thing We Are Solving Right Now

The exact issue reported was:

- `GetClusterState` was still showing a node as `status: "alive"` in cases where we expected failure detection and state degradation.
- In earlier runs, we also saw inconsistent combinations like high/critical `phi` with `alive` status.

So the current work focused on making the **status path end-to-end consistent** across:

1. Gossip communication
2. Failure detector calculations
3. Membership state transitions
4. Cluster state response mapping (`TaskService/GetClusterState`)

---

## 3. Problems We Faced

### Problem A: Heartbeat identity mismatch in gossip client paths

In outgoing gossip and anti-entropy rounds, successful peer communication was marking heartbeats using peer **address strings** (for example `d2os-node-3:50051`) instead of peer **logical node IDs** (`node-3`).

Why this matters:

- Detector state is keyed by peer ID.
- If one code path keys by address and another by node ID, liveness tracking becomes fragmented and confusing.
- Cluster response can appear inconsistent even when networking works.

### Problem B: Adaptive threshold formula had unit mismatch risk

`phi` is dimensionless, but threshold adaptation was using a direct `stddev` term in milliseconds:

- previous pattern: `base + k * stddev_ms`

This can cause threshold inflation and make suspicion transitions harder than intended.

### Problem C: Dead transition ordering in membership manager

`MarkDead` had logic that could mark detector dead before confirming Raft proposal success.

Why this matters:

- In distributed systems, state should move to `dead` only after commit/confirmation path is valid.
- Otherwise local detector and committed membership can diverge.

### Problem D: Cluster response could under-report detector severity

`GetClusterState` needed robust override behavior so stale membership `alive` does not hide detector `suspected/dead` signal in response output.

### Operational confusion factor (not a code bug)

With your current config (`base_threshold: 8.0`, gossip interval `500ms`), a node is not expected to flip immediately after stop.

- It can take around ~9s to cross suspicion and additional time for dead promotion.
- If queried too early, still seeing `alive` is expected.

---

## 4. What I Edited

## 4.1 Failure Detector

### File
- `internal/failuredetector/detector.go`

### Changes
- Added internal threshold helper to keep adaptive term dimensionless:
  - uses coefficient of variation style term (`stddev / mean`)
- Updated:
  - `AdaptiveThreshold()`
  - `Status()`
  to use the new threshold computation.

### Goal
- Keep threshold and phi in comparable scale.
- Prevent pathological threshold inflation.

---

## 4.2 Membership Manager

### File
- `internal/membership/manager.go`

### Changes
- `MarkDead(id)` now only proposes Raft dead entry.
- Detector dead marking moved to commit application path:
  - inside `ApplyCommit()` when event is `DEAD`.

### Goal
- Enforce commit-first semantics for dead transition.
- Prevent detector/membership divergence on failed proposals.

---

## 4.3 gRPC Cluster State Mapping

### File
- `internal/grpchandlers/handlers.go`

### Changes
- In `GetClusterState`, detector status can override stale membership status for observability:
  - if membership is not already dead, detector `suspected/dead` is reflected in output.

### Goal
- Ensure response payload reflects most meaningful live liveness signal.

---

## 4.4 Gossip Engine Heartbeat Identity

### Files
- `internal/gossip/engine.go`
- `internal/gossip/antientropy.go`

### Changes
- On successful peer exchange:
  - prefer `resp.NodeId` for heartbeat identity
  - fallback to peer target only if response node ID is absent

### Goal
- Keep detector keyed consistently by logical node IDs.

---

## 4.5 Tests Added/Updated

### Files
- `internal/membership/manager_test.go`
- `internal/gossip/engine_test.go`

### Changes
- Membership tests now validate dead-marking occurs after commit semantics.
- Gossip test validates detector heartbeat keying uses node ID, not transport address.

### Goal
- Prevent regression on the exact bugs fixed.

---

## 5. Verification Performed

After edits:

- `go test` passed for:
  - `./internal/gossip/...`
  - `./internal/failuredetector/...`
  - `./internal/membership/...`
  - `./internal/grpchandlers/...` (no direct test files, compile path checked)
- `go build ./cmd/node` passed.

---

## 6. Why You Might Still See `alive` in Some Snapshots

Even with correct code, early snapshots can still show `alive` because:

1. Detection is statistical and threshold-based (not instant).
2. You may be querying before enough time has elapsed.
3. Your current threshold settings are conservative (`base_threshold: 8.0`).

So if you stop a node and query immediately, `alive` may still be correct at that instant.

---

## 7. Current Expected Runtime Behavior

After rebuild/restart with latest code:

1. Stop one node (for example `d2os-node-3`).
2. Wait around 12-15 seconds.
3. Query cluster state.

Expected progression:

- first: `alive` (short window)
- then: `suspected`
- then: `dead` (after sustained suspicion + promotion path)

---

## 8. Summary

We are not doing random patching; we are solving **liveness correctness** for a distributed system:

- truthful node health
- correct failure transitions
- consistent detector keying
- commit-safe dead semantics
- accurate API observability

These fixes align directly with your PRD/problem-statement goals around self-healing behavior and adaptive failure detection.

---

## 9. Missing Context Added (Latest Reality)

### 9.1 Dashboard aggregation behavior vs gRPC behavior

There are currently two cluster views with different semantics:

1. `TaskService/GetClusterState` (gRPC, from node-1)
   - Uses node-1 local membership + detector perspective.
   - Can show `dead` nodes (for example node-3 with `phi=20`).

2. `GET /api/cluster` (dashboard aggregation)
   - Aggregates from **reachable** peers.
   - If a node is stopped/unreachable, it may disappear from this aggregated view instead of showing as `dead`.

This difference is expected with current implementation and is not necessarily a bug in failure detector logic.

### 9.2 Additional fixes applied after first draft

After the initial document version, we also fixed:

- Recursive fan-out issue in API aggregation:
  - Peer fetch now uses `GET /api/cluster?self_only=1` to prevent recursive peer fan-out loops and timeouts.
- Aggregated response correctness:
  - Only local node has `is_self=true` in aggregated output.
  - Peer rows in aggregated output now overlay local detector phi/status perspective (instead of staying all zeros).

---

## 10. Progress Status for the 8 Backend Problems

Status legend:
- **Solved** = implemented and verified in current flow
- **Partial** = core implemented, but still has known gap
- **Pending** = not completed yet

1. Real gossip communication between nodes  
Status: **Solved**
- `gossipRound()` performs real gRPC exchange (`ExchangeState`)
- sends/receives `GossipMessage`
- merges remote vector/state

2. Full anti-entropy synchronization  
Status: **Solved**
- digest exchange exists
- mismatch triggers full-state sync merge path

3. Dead-node-triggered task reassignment wiring  
Status: **Solved**
- dead membership commit path is wired to task transfer/reassignment flow
- commit-first semantics corrected

4. Transparent task forwarding  
Status: **Solved (gRPC)** / **Partial (HTTP path)**
- gRPC `SubmitTask` forwarding to owner is implemented
- HTTP task submission path is more limited and not fully equivalent to gRPC forwarding semantics

5. Membership service completion  
Status: **Pending**
- proto exists, but full `MembershipService` RPC registration/use is not completed end-to-end

6. Metrics updates from actual runtime events  
Status: **Partial**
- core collectors exist and some paths are wired
- not all business events fully drive metrics with complete coverage

7. Stronger backend tests for handler-level behavior  
Status: **Pending**
- still missing direct tests for `apihandler`, `grpchandlers`, `metrics`, `eventstore`

8. Real multi-node scoped Raft membership consensus  
Status: **Pending (major)**
- current design still behaves as per-node/single-member Raft behavior for membership commits
- true shared multi-node Raft consensus group is not completed yet

---

## 11. What We Are About To Solve Next

Recommended immediate next steps (in order):

1. Complete MembershipService end-to-end wiring (Problem 5)  
2. Strengthen handler-level/backend tests (Problem 7)  
3. Finish metrics event wiring (Problem 6)  
4. Then tackle real multi-node Raft consensus (Problem 8)

Rationale:
- This gives faster confidence and safer regression control before attempting the hardest architectural step (multi-node Raft group).
