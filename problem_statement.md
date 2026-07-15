# D²OS — Problem Statement

> **Document Type:** Problem Statement
> **Version:** 1.0 — Initial Release
> **Project:** D²OS (Decentralized Distributed Orchestration System) — Final Year Project
> **Status:** Finalized

---

## Table of Contents

1. [Background and Motivation](#1-background-and-motivation)
2. [Problem Statement](#2-problem-statement)
   - 2.1 [Single Point of Failure](#21-single-point-of-failure)
   - 2.2 [Scalability Bottlenecks](#22-scalability-bottlenecks)
   - 2.3 [High Coordination Overhead](#23-high-coordination-overhead)
   - 2.4 [Inadequate Failure Detection](#24-inadequate-failure-detection)
   - 2.5 [Absence of Partition Tolerance](#25-absence-of-partition-tolerance)
   - 2.6 [Clock Drift and Lease Reliability](#26-clock-drift-and-lease-reliability)
   - 2.7 [Lack of Observability and Empirical Validation](#27-lack-of-observability-and-empirical-validation)
   - 2.8 [Security and Node Authentication](#28-security-and-node-authentication)
3. [Gaps in Existing Decentralized Approaches](#3-gaps-in-existing-decentralized-approaches)
4. [Proposed Solution](#4-proposed-solution)
   - 4.1 [Core Decentralized Architecture](#41-core-decentralized-architecture)
   - 4.2 [Adaptive Phi Threshold Tuning](#42-adaptive-phi-threshold-tuning-novel-contribution)
   - 4.3 [Lightweight Partial Consensus for Critical Metadata](#43-lightweight-partial-consensus-for-critical-metadata)
   - 4.4 [Load-Aware Task Placement](#44-load-aware-task-placement)
   - 4.5 [Clock-Skew-Tolerant Lease Management](#45-clock-skew-tolerant-lease-management)
   - 4.6 [Systematic Fault Injection Evaluation](#46-systematic-fault-injection-evaluation)
   - 4.7 [Real-Time Observability Dashboard](#47-real-time-observability-dashboard)
5. [Research Questions](#5-research-questions)
6. [Project Objectives](#6-project-objectives)
7. [Significance and Expected Contributions](#7-significance-and-expected-contributions)
8. [Known Limitations and Scope Boundaries](#8-known-limitations-and-scope-boundaries)

---

## 1. Background and Motivation

Modern distributed computing infrastructure increasingly demands orchestration systems capable of managing large numbers of nodes, workloads, and failures across dynamic environments. Traditional centralized orchestration frameworks such as **Kubernetes**, while mature and widely adopted, are architecturally dependent on a central control plane. This central controller is responsible for health monitoring, task scheduling, state tracking, and failure recovery across the entire cluster.

As distributed deployments scale beyond enterprise data centers into **edge computing environments** — including IoT deployments, fog computing nodes, and geographically distributed micro-data centers — the limitations of centralized orchestration become structurally unavoidable:

- The central controller becomes a **single point of failure**
- It introduces a **scalability bottleneck** that worsens with cluster size
- It generates **high coordination overhead** that is ill-suited for resource-constrained or intermittently connected environments

These challenges motivate the design and implementation of **D²OS (Decentralized Distributed Orchestration System)** — a peer-to-peer orchestration framework where nodes autonomously coordinate using lightweight distributed protocols, eliminating the need for any central authority.

---

## 2. Problem Statement

Centralized orchestration systems exhibit several fundamental architectural weaknesses that limit their applicability in modern distributed and edge computing environments.

### 2.1 Single Point of Failure

In centralized systems, the failure of the controller node **halts system-wide task scheduling and recovery operations**. There is no fallback mechanism; the entire cluster enters a degraded or inoperable state until the controller is restored. This creates an unacceptable reliability guarantee for latency-sensitive or safety-critical applications.

### 2.2 Scalability Bottlenecks

As the number of managed nodes grows, the central controller must process **exponentially more state updates, health checks, and scheduling decisions**. This bottleneck limits horizontal scalability and introduces increasing scheduling latency at scale, undermining the performance benefits of adding new compute resources.

### 2.3 High Coordination Overhead

Centralized schedulers must maintain a globally consistent view of system state, requiring **frequent synchronization** between all nodes and the controller. This generates significant network overhead and computational cost, making centralized approaches poorly suited for bandwidth-constrained edge environments.

### 2.4 Inadequate Failure Detection

Binary (alive/dead) failure detection models, common in centralized systems, are **prone to false positives** under variable network conditions such as transient delays, packet loss, or clock drift. Premature failure declarations lead to unnecessary task redistribution, wasted resources, and potential duplicate execution of tasks.

### 2.5 Absence of Partition Tolerance

Existing lightweight decentralized proposals **lack a defined strategy for handling network partitions** — scenarios where subsets of nodes become temporarily unreachable from each other. Without a partition tolerance mechanism, split-brain conditions can arise, causing conflicting ownership claims over tasks and inconsistent cluster state.

### 2.6 Clock Drift and Lease Reliability

Lease-based task ownership mechanisms, used to prevent duplicate execution, **depend on synchronized clocks** across nodes. In practice, clocks drift unpredictably. Without accounting for clock skew, lease expiry comparisons between nodes are unreliable — a lease may be considered expired on one node while still considered valid on another.

### 2.7 Lack of Observability and Empirical Validation

Existing decentralized orchestration proposals predominantly remain theoretical or are evaluated under idealized conditions. There is a significant gap in **empirical validation**: most systems lack instrumentation for observing internal state (gossip convergence time, suspicion levels, ring rebalancing), and are not subjected to systematic fault injection testing that would reveal how they behave under real-world failure scenarios.

### 2.8 Security and Node Authentication

Fully open peer-to-peer architectures present a critical attack surface: **any process can join the cluster**, inject false gossip messages, or claim task ownership. This is particularly concerning in edge environments, which are often physically insecure. No lightweight decentralized orchestration system has addressed node authentication and message integrity as a core design concern.

---

## 3. Gaps in Existing Decentralized Approaches

Prior work in decentralized orchestration and peer-to-peer coordination addresses some of these concerns in isolation but fails to produce a cohesive, production-oriented system. Specifically, the following gaps remain unaddressed:

- Gossip-based membership protocols exist but **lack adaptive fanout tuning** for heterogeneous network conditions
- Phi Accrual failure detectors are theoretically well-understood but **rarely implemented with adaptive threshold adjustment** based on observed inter-arrival time variance
- Consistent hashing provides deterministic task assignment but **does not account for node load**, leading to hotspots under skewed workloads
- Lease-based conflict prevention mechanisms **ignore clock drift**, creating correctness risks in practice
- No existing lightweight system combines gossip-based membership, Phi Accrual detection, consistent hashing, and partial consensus for critical metadata **in a single evaluated implementation**
- **Empirical comparison** of decentralized orchestration against centralized baselines under fault injection is absent from the literature for edge-scale deployments

---

## 4. Proposed Solution

D²OS addresses the identified gaps through the following original contributions:

### 4.1 Core Decentralized Architecture

D²OS implements a **symmetric peer-to-peer architecture** where every node performs identical roles. There is no leader, no controller, and no privileged process. Membership is managed via a gossip protocol with partial views, task assignment uses consistent hashing, and failure detection uses the Phi Accrual model — all operating without centralized coordination.

### 4.2 Adaptive Phi Threshold Tuning *(Novel Contribution)*

Unlike standard Phi Accrual implementations that use a fixed suspicion threshold, D²OS implements a **sliding window mechanism** that dynamically adjusts the phi threshold based on observed inter-arrival time variance per node:

```
threshold = base_threshold + k × stddev(inter_arrival_window)
```

This adaptive tuning reduces false positives in variable network environments and is experimentally evaluated against a static-threshold baseline.

### 4.3 Lightweight Partial Consensus for Critical Metadata

To address the strongest consistency criticism of pure gossip-based systems, D²OS incorporates a **scoped Raft consensus layer** applied exclusively to cluster membership state (node join, node leave, confirmed failure). Task distribution and execution remain fully decentralized. This hybrid approach achieves reliable membership convergence without sacrificing the scalability of decentralized task management.

### 4.4 Load-Aware Task Placement

The consistent hashing ring is extended with a **node weight factor** derived from real-time CPU and memory utilization:

```
weight = 1.0 − (cpu_util × 0.6 + mem_util × 0.4)
```

Nodes with `weight ≤ 0.2` (i.e., >80% combined load) are skipped in ring assignment. This prevents hotspot formation under skewed workloads.

### 4.5 Clock-Skew-Tolerant Lease Management

Lease expiry checks incorporate a **configurable clock skew tolerance window**, preventing premature or delayed expiry decisions caused by inter-node clock drift. This directly addresses the correctness risk identified in §2.6.

### 4.6 Systematic Fault Injection Evaluation

The system is evaluated under a structured fault injection test suite using **Linux `tc netem`** within a Dockerized cluster environment. Test scenarios include:

| Fault Type | Tool |
|------------|------|
| Node crash | `docker stop` |
| Network partition | `tc netem` + `iptables` |
| Packet loss | `tc netem loss <pct>%` |
| Link delay | `tc netem delay <ms>ms` |
| Clock skew | Artificial offset injection |

Metrics collected: gossip convergence time, task reassignment latency, false positive failure detection rate, task duplication count.

### 4.7 Real-Time Observability Dashboard

A lightweight web-based observability interface provides live visibility into:

- Node membership and health status
- Per-node φ (phi) suspicion values
- Hash ring distribution
- Task ownership map
- Reassignment event logs

---

## 5. Research Questions

This project is guided by the following primary research questions:

1. Does **adaptive phi threshold tuning** measurably reduce false positive failure detection rates compared to a static threshold, across varying network delay distributions?

2. What is the **task reassignment latency** of D²OS under single-node, multi-node, and network partition failure scenarios, and how does it compare to a centralized Redis-based baseline?

3. Does **load-aware consistent hashing** reduce task completion latency and improve resource utilization balance compared to standard consistent hashing under skewed workload distributions?

4. How does the **scoped Raft membership layer** affect gossip convergence time and overall system overhead relative to a pure gossip implementation?

---

## 6. Project Objectives

| # | Objective | Priority |
|---|-----------|----------|
| 1 | Design and implement a fully decentralized orchestration system in Go using gRPC | `P0` |
| 2 | Implement and evaluate adaptive Phi Accrual failure detection with dynamic threshold adjustment | `P0` |
| 3 | Integrate a scoped Raft consensus layer for cluster membership management | `P0` |
| 4 | Extend consistent hashing with real-time load-aware node weighting | `P0` |
| 5 | Implement clock-skew-tolerant lease management for task ownership | `P0` |
| 6 | Build a fault injection test suite using Docker and `tc netem` | `P0` |
| 7 | Develop a real-time observability dashboard for cluster state visualization | `P0` |
| 8 | Empirically compare D²OS against a centralized baseline across defined performance metrics | `P1` |

---

## 7. Significance and Expected Contributions

This project makes the following **original contributions** to the field of distributed systems:

- **Working implementation** of a fully decentralized orchestration system validated under systematic fault injection — which does not currently exist as an open-source reference
- **Adaptive Phi Accrual failure detector** with empirical evaluation — a concrete improvement over the standard fixed-threshold model
- **Hybrid architecture** combining gossip-based coordination with scoped Raft consensus — demonstrating a practical consistency-scalability tradeoff for edge orchestration
- **Empirical dataset** comparing decentralized and centralized orchestration across fault scenarios — addressing the current lack of such benchmarks in the literature

> The system is designed to be particularly applicable to **edge computing environments** characterized by resource constraints, intermittent connectivity, and the physical infeasibility of maintaining a reliable central controller.

---

## 8. Known Limitations and Scope Boundaries

| Limitation | Justification |
|------------|---------------|
| Eventual consistency only — no strong consistency | Intentional CAP tradeoff: availability + partition tolerance over consistency |
| No node authentication or message integrity in v1.0 | Trusted network assumption; documented as future enhancement |
| No globally optimal scheduling (bin-packing, multi-dimensional) | Load-aware hashing provides practical improvement without centralized optimizer |
| Evaluation in simulated environment (Docker on single host or small LAN) | Results are indicative, not representative of large-scale production deployments |

---

*D²OS Problem Statement v1.0 — Final Year Project*
