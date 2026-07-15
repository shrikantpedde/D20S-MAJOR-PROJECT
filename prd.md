# D²OS — Product Requirements Document (PRD)

> **Document Type:** Product Requirements Document (PRD)
> **Version:** 1.0 — Initial Release
> **Project:** D²OS (Decentralized Distributed Orchestration System) — Final Year Project
> **Language / Stack:** Go (Golang), gRPC, Docker, HTML/JS
> **Status:** In Development

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Product Overview](#2-product-overview)
   - 2.1 [Product Vision](#21-product-vision)
   - 2.2 [Product Goals](#22-product-goals)
   - 2.3 [What D²OS Is NOT](#23-what-d²os-is-not)
   - 2.4 [Target Environments](#24-target-environments)
3. [Stakeholders and User Personas](#3-stakeholders-and-user-personas)
   - 3.1 [Persona 1 — System Operator](#31-persona-1--system-operator)
   - 3.2 [Persona 2 — Application Developer](#32-persona-2--application-developer)
   - 3.3 [Persona 3 — Academic Evaluator](#33-persona-3--academic-evaluator)
4. [Functional Requirements](#4-functional-requirements)
   - 4.1 [Node Bootstrap and Cluster Formation](#41-node-bootstrap-and-cluster-formation)
   - 4.2 [Gossip Protocol — Membership Management](#42-gossip-protocol--membership-management)
   - 4.3 [Failure Detection — Adaptive Phi Accrual](#43-failure-detection--adaptive-phi-accrual)
   - 4.4 [Task Management](#44-task-management--submission-assignment-and-execution)
   - 4.5 [Membership Consensus — Scoped Raft Layer](#45-membership-consensus--scoped-raft-layer)
   - 4.6 [Observability Dashboard](#46-observability-dashboard)
   - 4.7 [Fault Injection and Testing Framework](#47-fault-injection-and-testing-framework)
5. [Non-Functional Requirements](#5-non-functional-requirements)
   - 5.1 [Performance](#51-performance)
   - 5.2 [Reliability and Availability](#52-reliability-and-availability)
   - 5.3 [Scalability](#53-scalability)
   - 5.4 [Maintainability and Code Quality](#54-maintainability-and-code-quality)
   - 5.5 [Deployability](#55-deployability)
6. [System Architecture — User-Facing View](#6-system-architecture--user-facing-view)
   - 6.1 [Internal Node Modules](#61-internal-node-modules)
   - 6.2 [External Interfaces](#62-external-interfaces)
7. [User Stories](#7-user-stories)
   - 7.1 [System Operator Stories](#71-system-operator-stories)
   - 7.2 [Application Developer Stories](#72-application-developer-stories)
   - 7.3 [Academic Evaluator Stories](#73-academic-evaluator-stories)
8. [Constraints and Assumptions](#8-constraints-and-assumptions)
9. [Requirements Priority Summary](#9-requirements-priority-summary)
10. [Glossary](#10-glossary)

---

## 1. Executive Summary

**D²OS (Decentralized Distributed Orchestration System)** is a peer-to-peer distributed computing framework that enables a cluster of nodes to autonomously coordinate task execution, detect failures, and rebalance workloads — entirely without a central controller.

Unlike Kubernetes or similar orchestration platforms that rely on a master node, every D²OS node is **architecturally identical** and capable of independently making scheduling, failure detection, and recovery decisions. The system achieves fault tolerance through three complementary mechanisms:

- **Gossip-based** membership management
- **Phi Accrual** failure detection
- **Consistent hashing** for deterministic task assignment

D²OS is designed for developers and researchers working in distributed computing, edge environments, and resource-constrained deployments where the overhead and single-point-of-failure risk of centralized orchestration is unacceptable.

---

## 2. Product Overview

### 2.1 Product Vision

> *"A distributed orchestration system where no single node is indispensable — the cluster heals itself, redistributes work automatically, and scales without a coordinator."*

### 2.2 Product Goals

- Eliminate the single point of failure present in centralized orchestration systems
- Enable any node to join or leave the cluster without manual intervention or reconfiguration
- Automatically detect and recover from node failures within a configurable detection window
- Distribute tasks deterministically using consistent hashing with load-aware weighting
- Provide real-time observability into cluster health, task ownership, and failure events
- Achieve measurably lower coordination overhead compared to centralized alternatives at equivalent cluster sizes

### 2.3 What D²OS Is NOT

| It is NOT | Because |
|-----------|---------|
| A container orchestration platform | It does not manage Docker containers or pods |
| A strongly consistent system | It operates under eventual consistency by design |
| A job queue or message broker | It coordinates *which node* executes a task, not the task itself |
| A resource-negotiation scheduler | No CPU/memory reservation; uses load-aware hashing instead |

### 2.4 Target Environments

| Environment | Description | Why D²OS Fits |
|-------------|-------------|---------------|
| Edge Computing | IoT gateways, fog nodes with unreliable connectivity | No stable central node available |
| Research Clusters | University or lab compute clusters running simulations | Low overhead, easy deployment |
| Microservice Testing | Dev environments simulating distributed failures | Fault injection, Docker-native |
| Academic Evaluation | FYP / thesis benchmarking against centralized systems | Built-in metrics and observability |

---

## 3. Stakeholders and User Personas

### 3.1 Persona 1 — System Operator

| Attribute | Details |
|-----------|---------|
| **Name** | Arun, DevOps / Infrastructure Engineer |
| **Technical Level** | High — comfortable with CLI, Docker, networking, distributed systems |
| **Primary Goal** | Deploy a D²OS cluster, monitor health in real-time, and trust it to recover autonomously from node failures without manual intervention |
| **Pain Points** | Managing restarts of crashed central schedulers; lack of visibility into why tasks were reassigned; noisy failure alerts causing alert fatigue |
| **Needs from D²OS** | Simple cluster bootstrap, real-time dashboard, configurable failure thresholds, clear logs of reassignment events |

### 3.2 Persona 2 — Application Developer

| Attribute | Details |
|-----------|---------|
| **Name** | Priya, Backend / Distributed Systems Developer |
| **Technical Level** | Medium-High — writes Go services, understands gRPC, familiar with task queues |
| **Primary Goal** | Submit tasks to the D²OS cluster and rely on the system to assign, execute, and recover tasks without writing custom scheduling logic |
| **Pain Points** | Duplicate task execution when a node crashes mid-run; unclear ownership when two nodes claim the same task; complex setup for failure testing |
| **Needs from D²OS** | Clean task submission API, lease-based execution guarantees, deterministic assignment, fault injection tooling for integration testing |

### 3.3 Persona 3 — Academic Evaluator

| Attribute | Details |
|-----------|---------|
| **Name** | Dr. Ramesh, Project Supervisor / Examiner |
| **Technical Level** | Expert — deep knowledge of distributed systems theory, CAP theorem, consensus protocols |
| **Primary Goal** | Evaluate whether the system meets its stated claims with reproducible empirical evidence |
| **Pain Points** | Unverifiable performance claims; systems that only demonstrate happy-path behavior; no comparison with baseline systems |
| **Needs from D²OS** | Structured benchmark reports, fault injection test results, comparison data vs. centralized baseline, live demonstration via dashboard |

---

## 4. Functional Requirements

> **Priority tags:** `[P0]` Must have · `[P1]` Should have · `[P2]` Nice to have

### 4.1 Node Bootstrap and Cluster Formation

| ID | Requirement | Priority | Persona |
|----|-------------|----------|---------|
| FR-01 | A node must be startable with a single command, specifying only its own address and at least one known peer address | `P0` | Operator |
| FR-02 | A new node must automatically discover other cluster members via the gossip protocol within 30 seconds of joining | `P0` | Operator |
| FR-03 | A node must announce its departure gracefully before shutting down, triggering immediate membership update propagation | `P0` | Operator |
| FR-04 | Each node must maintain a local membership list with node ID, address, status (alive/suspected/dead), and last-seen timestamp | `P0` | Developer |
| FR-05 | The system must support a minimum cluster size of 3 nodes and scale to at least 20 nodes in a Docker-based test environment | `P0` | Evaluator |

### 4.2 Gossip Protocol — Membership Management

| ID | Requirement | Priority | Persona |
|----|-------------|----------|---------|
| FR-06 | Each node must periodically select a random subset of peers (fanout) and exchange its current membership state | `P0` | Operator |
| FR-07 | The gossip interval and fanout size must be configurable via the node's configuration file | `P0` | Operator |
| FR-08 | Gossip messages must include: sender node ID, vector timestamp, and list of known node states | `P0` | Developer |
| FR-09 | Membership state must converge across all live nodes within a configurable convergence window (default: 10 gossip rounds) | `P0` | Evaluator |
| FR-10 | The system must implement an anti-entropy mechanism: nodes must periodically exchange full state digests to reconcile divergence | `P1` | Evaluator |

### 4.3 Failure Detection — Adaptive Phi Accrual

| ID | Requirement | Priority | Persona |
|----|-------------|----------|---------|
| FR-11 | Each node must compute a per-peer suspicion value (φ) based on inter-heartbeat arrival time statistics | `P0` | Operator |
| FR-12 | A node must be marked as 'suspected' when its φ value exceeds a configurable threshold, and 'dead' after sustained suspicion | `P0` | Operator |
| FR-13 | The φ threshold must adapt dynamically using a sliding window of observed inter-arrival variance per peer node | `P0` | Evaluator |
| FR-14 | A suspected node that resumes sending heartbeats must be automatically reinstated to 'alive' status without manual intervention | `P0` | Operator |
| FR-15 | The system must log each failure detection event with: node ID, detection timestamp, φ value at detection, and reason | `P1` | Evaluator |
| FR-16 | The failure detector must expose per-peer φ values through the node's metrics API for real-time monitoring | `P1` | Operator |

### 4.4 Task Management — Submission, Assignment, and Execution

| ID | Requirement | Priority | Persona |
|----|-------------|----------|---------|
| FR-17 | A task must be submittable to any node in the cluster via a gRPC API call; the receiving node routes it to the correct owner | `P0` | Developer |
| FR-18 | Task ownership must be determined by consistent hashing: `Hash(taskID)` maps to the closest clockwise node on the ring | `P0` | Developer |
| FR-19 | Nodes with CPU or memory utilization above a configurable threshold (default: 80%) must be skipped in hash ring assignment | `P0` | Operator |
| FR-20 | Each task must carry a lease: `TaskID`, `OwnerNode`, `LeaseExpiry`. Execution is permitted only if the executing node is the current owner and the lease is valid | `P0` | Developer |
| FR-21 | Lease expiry comparison must apply a configurable clock skew tolerance window (default: ±500ms) to account for inter-node clock drift | `P0` | Developer |
| FR-22 | When a node is confirmed dead, its tasks must be automatically transferred to the next eligible node on the consistent hash ring | `P0` | Operator |
| FR-23 | The task submission API must return a task receipt containing: TaskID, assigned owner node, lease expiry time, and estimated execution start | `P1` | Developer |

### 4.5 Membership Consensus — Scoped Raft Layer

| ID | Requirement | Priority | Persona |
|----|-------------|----------|---------|
| FR-24 | Critical membership state changes (confirmed node join, confirmed node death) must be committed via a scoped Raft consensus round before being applied | `P0` | Evaluator |
| FR-25 | The Raft layer must apply only to cluster membership metadata; task assignment and execution must remain fully decentralized | `P0` | Evaluator |
| FR-26 | The system must remain operational if fewer than a minority of nodes are unavailable (majority quorum required for membership changes only) | `P1` | Evaluator |

### 4.6 Observability Dashboard

| ID | Requirement | Priority | Persona |
|----|-------------|----------|---------|
| FR-27 | Each node must expose a `/metrics` HTTP endpoint returning: node status, current φ values per peer, task count, CPU/memory utilization, and gossip round count | `P0` | Operator |
| FR-28 | A web-based dashboard must aggregate metrics from all live nodes and display: cluster topology map, per-node health indicators, hash ring visualization, and live task distribution | `P0` | Operator |
| FR-29 | The dashboard must display a real-time event log showing: node join/leave/failure events, task reassignment events, and Raft commit events with timestamps | `P0` | Evaluator |
| FR-30 | The dashboard must refresh automatically at a configurable interval (default: 3 seconds) without requiring a manual page reload | `P1` | Operator |
| FR-31 | The dashboard must allow an operator to trigger a manual fault injection (kill a node, introduce delay) directly from the UI for demonstration purposes | `P2` | Evaluator |

### 4.7 Fault Injection and Testing Framework

| ID | Requirement | Priority | Persona |
|----|-------------|----------|---------|
| FR-32 | The system must include a test harness capable of simulating: single-node crashes, multi-node crashes, network partitions, packet loss (%), and link delay injection | `P0` | Evaluator |
| FR-33 | Fault injection must be achievable without modifying node source code, using Docker network controls (`tc netem`) or `docker stop`/`pause` commands | `P0` | Evaluator |
| FR-34 | The test harness must automatically collect and export: gossip convergence time, task reassignment latency, false positive rate, and duplicate execution count | `P0` | Evaluator |
| FR-35 | A baseline test suite must run an equivalent workload against a centralized Redis-based task queue for direct performance comparison | `P1` | Evaluator |

---

## 5. Non-Functional Requirements

### 5.1 Performance

| Metric | Target | Measurement Method |
|--------|--------|--------------------|
| Gossip convergence time | ≤ 10 gossip rounds on a 10-node cluster | Dashboard round counter |
| Task reassignment latency | ≤ 1 second from failure detection to task pickup | Fault injection test harness |
| False positive failure rate | < 5% under 50ms simulated link delay | `tc netem` delay injection |
| Duplicate task execution | Zero duplicates under normal partition scenarios | Task log analysis |
| Per-node CPU overhead (idle) | < 3% CPU on a 4-core node at 10-node cluster | Docker stats / metrics endpoint |
| gRPC message latency | < 5ms p99 on LAN / Docker bridge network | gRPC interceptor timing |

### 5.2 Reliability and Availability

- The cluster must remain operational for task submission and execution **as long as at least one node is alive** (availability over consistency)
- Membership changes (Raft commits) require a quorum of alive nodes; the system degrades gracefully below quorum rather than crashing
- **No task must be permanently lost** due to a single-node failure — all tasks must be reassigned within the reassignment latency SLA

### 5.3 Scalability

- Adding a new node to the cluster must **not require stopping or reconfiguring** any existing node
- Gossip overhead per node must grow at **O(log N)** with cluster size, not O(N)
- The hash ring must rebalance **only the tasks owned by the departing or failed node**; all other task assignments must remain stable

### 5.4 Maintainability and Code Quality

- All core modules (gossip, failure detector, task manager, hash ring) must be **independently testable** with unit tests
- The codebase must follow **standard Go project layout** conventions and include package-level documentation
- Configuration must be **fully externalized** to a single config file (YAML/TOML); no hardcoded network addresses or thresholds

### 5.5 Deployability

- The entire cluster must be deployable with a **single `docker-compose up` command** for development and demonstration purposes
- Each node binary must be **statically compiled** and runnable without any external runtime dependencies other than the OS
- The observability dashboard must be accessible via a **standard web browser** at a configurable port (default: 8080)

---

## 6. System Architecture — User-Facing View

### 6.1 Internal Node Modules

Each D²OS node runs a single binary containing four cooperating modules:

| Module | Responsibility | User-Visible Behavior |
|--------|----------------|----------------------|
| **Membership Manager** | Maintains the live node list; integrates Raft commits for confirmed state changes | Nodes appear/disappear on dashboard within convergence window |
| **Gossip Engine** | Periodically selects random peers and exchanges membership state; handles anti-entropy sync | Cluster state stays consistent without manual refresh |
| **Failure Detector** | Computes per-peer φ values; adaptive threshold tuning; emits suspected/dead events | φ values visible on dashboard; automatic task recovery on failure |
| **Task Manager** | Owns hash ring; assigns tasks; manages leases; transfers ownership on failure | Tasks submitted to any node; ownership is transparent and automatic |

### 6.2 External Interfaces

| Interface | Protocol | Description |
|-----------|----------|-------------|
| **Task Submission API** | gRPC | `SubmitTask(taskID, payload, ttl)` → `TaskReceipt`. Any node accepts submissions and routes internally |
| **Cluster Query API** | gRPC | `GetClusterState()` → node list with status, φ values, task counts, and ring positions |
| **Metrics Endpoint** | HTTP/JSON | `GET /metrics` returns JSON with node health, φ values, task counts, CPU/mem stats |
| **Observability Dashboard** | HTTP (Browser) | Web UI served from any node on port 8080; auto-refreshes cluster state every 3 seconds |
| **Inter-Node Gossip** | gRPC (streaming) | Internal protocol. Uses gRPC bidirectional streaming for efficient state exchange |

---

## 7. User Stories

> Format: *As a [persona], I want to [goal], so that [benefit].*

### 7.1 System Operator Stories

| ID | User Story | Acceptance Criteria |
|----|------------|---------------------|
| US-01 | As an operator, I want to start a 5-node cluster with a single `docker-compose up` command, so that I can demonstrate the system without manual node configuration | Cluster forms within 30s; all nodes visible on dashboard |
| US-02 | As an operator, I want to see live φ values for every peer on the dashboard, so that I can distinguish slow nodes from actually dead ones | φ graph updates every 3s; suspected vs. dead states visually distinct |
| US-03 | As an operator, I want to kill a node and watch the cluster self-heal automatically within 2 seconds, so that I can demonstrate fault tolerance without manual recovery commands | Tasks reassigned; dead node removed from ring; dashboard reflects changes |
| US-04 | As an operator, I want to configure the gossip interval, fanout, and φ threshold from a YAML file, so that I can tune the system for different network environments without recompiling | Config changes take effect on restart; documented config schema available |

### 7.2 Application Developer Stories

| ID | User Story | Acceptance Criteria |
|----|------------|---------------------|
| US-05 | As a developer, I want to submit a task to any node and receive a receipt with the assigned owner, so that I can track task ownership without knowing the cluster topology | Receipt returned in <100ms; owner node ID and lease expiry included |
| US-06 | As a developer, I want to guarantee that a task is never executed twice simultaneously, so that my workloads remain idempotent even during node failures | Zero duplicate executions observed in fault injection test suite |
| US-07 | As a developer, I want the task assignment to be deterministic (same task always goes to the same node in a stable cluster), so that I can reason about task locality | `Hash(taskID)` consistently maps to same node across 100 repeated submissions |
| US-08 | As a developer, I want to test my application against simulated cluster failures without modifying D²OS source code, so that I can integrate failure testing into my CI pipeline | `tc netem` and `docker stop` scripts provided and documented |

### 7.3 Academic Evaluator Stories

| ID | User Story | Acceptance Criteria |
|----|------------|---------------------|
| US-09 | As an evaluator, I want to run a reproducible benchmark comparing D²OS and a Redis-based baseline, so that I can verify the performance claims in the FYP report | Benchmark script provided; outputs CSV with per-run metrics |
| US-10 | As an evaluator, I want to see that adaptive φ tuning produces measurably fewer false positives than static threshold, so that I can assess the originality of the contribution | Test results comparing static vs. adaptive modes exported in benchmark report |
| US-11 | As an evaluator, I want to observe the system live during a demonstration with faults injected in real-time, so that I can verify the system behaves as described | Dashboard demo mode; fault injection from UI; visible reassignment events |

---

## 8. Constraints and Assumptions

### Technical Constraints

- The system is implemented exclusively in **Go (Golang)** to leverage goroutine-based concurrency and low-latency networking
- Inter-node communication uses **gRPC only**; no raw TCP sockets or HTTP REST for internal messaging
- The evaluation environment uses **Docker Compose** on a single host or small LAN; wide-area network behavior is simulated via `tc netem`
- **Persistent storage is out of scope** for task state; all state is in-memory within each node process

### Assumptions

- All nodes run the **same version** of the D²OS binary; rolling upgrades are out of scope
- The network between nodes is a **trusted, private network**; no node authentication or TLS is required in v1.0
- Tasks submitted to D²OS are **idempotent at the application level**; D²OS provides at-least-once delivery semantics with deduplication via lease enforcement
- **Clock skew between nodes does not exceed ±2 seconds**; larger skew is a configuration error, not a system fault

---

## 9. Requirements Priority Summary

| Priority | Meaning | FR Count | Must Ship? |
|----------|---------|----------|------------|
| `P0` — Must Have | Core system correctness; system cannot be demonstrated without these | 24 | ✅ Yes |
| `P1` — Should Have | Significantly improves quality, observability, or evaluation depth; important for FYP grade | 9 | ⚠️ Strongly Recommended |
| `P2` — Nice to Have | Enhances demonstration experience but does not affect correctness or evaluation validity | 2 | 🔵 Optional |

---

## 10. Glossary

| Term | Definition |
|------|------------|
| **Gossip Protocol** | A peer-to-peer communication pattern where each node periodically shares its known state with a random subset of peers, achieving eventual consistency without a central coordinator |
| **Phi Accrual (φ)** | A failure detection algorithm that produces a continuous suspicion value (φ) per peer based on heartbeat inter-arrival statistics, rather than a binary alive/dead signal |
| **Consistent Hashing** | A hashing scheme where both nodes and tasks are mapped onto a circular ring. Each task is assigned to the nearest clockwise node, minimizing reassignment when nodes join or leave |
| **Lease** | A time-bound ownership token assigned to a node for a specific task. A node may only execute a task if it holds the current, unexpired lease, preventing duplicate execution |
| **Raft** | A consensus algorithm that ensures a group of nodes agree on a sequence of log entries. In D²OS, Raft is scoped to cluster membership decisions only |
| **Anti-Entropy** | A periodic full-state reconciliation process between two nodes to detect and resolve divergence caused by message loss or network delays |
| **Fan-out** | The number of random peers a node contacts in each gossip round. Higher fan-out speeds convergence at the cost of more network messages |
| **CAP Theorem** | A theoretical result stating that a distributed system can guarantee at most two of: Consistency, Availability, and Partition Tolerance. D²OS chooses Availability and Partition Tolerance (AP) |
| **tc netem** | A Linux kernel traffic control module used to simulate network impairments (delay, packet loss, corruption) for testing distributed systems |

---

*D²OS PRD v1.0 — Final Year Project*
