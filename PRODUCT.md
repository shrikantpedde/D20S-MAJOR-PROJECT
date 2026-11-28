# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

Engineers/operators and developers/evaluators use the dashboard to understand cluster health and workload distribution, and to manage nodes and submit workloads. The user confirmed both audiences and both jobs are equally important.

## Product Purpose

D²OS provides a distributed task-orchestration system and a live dashboard for monitoring its cluster and operating workloads and nodes.

## Positioning

The repository describes D²OS as combining gossip-based membership dissemination, adaptive failure detection, and Raft-committed membership transitions to keep task ownership stable under node failures and network faults.

## Operating Context

Users view the web dashboard while a local or demo cluster is running, commonly through Docker Compose. The page presents live cluster membership, node health, workload ownership, topology changes, and recent events.

## Capabilities and Constraints

- The dashboard reads live cluster, event, and workload data from the existing HTTP API.
- Users can add nodes up to the 10-node cluster capacity, remove nodes while retaining at least 3 active nodes, and rejoin or sync nodes.
- Users can submit individual workloads or batches through the existing task API.
- Preserve all existing node, workload, and API behavior during visual redesign work.
- The interface should make both operational control and demonstration of workload distribution clear.

## Brand Commitments

D²OS is the product name. The existing dashboard identifies itself as the D2OS Control Plane and Distributed Systems / Live Monitor. No separate logo or brand asset system is present in the repository.

## Evidence on Hand

The repository README documents the distributed architecture and local Docker quick start. The dashboard and API handlers provide live cluster, task, and event data. The project contains no confirmed customer quotes, case studies, or benchmark claims; do not invent any.

## Product Principles

- Show current cluster and workload state clearly.
- Keep node and workload actions connected to the existing system behavior.
- Make distribution and cluster changes understandable to both operators and evaluators.
