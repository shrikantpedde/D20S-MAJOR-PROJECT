# D²OS (Decentralized Distributed Orchestration System)

## What is D²OS
D²OS is a peer-to-peer distributed task orchestration backend written in Go that combines gossip-based membership dissemination, adaptive failure detection, and Raft-committed membership transitions to keep task ownership stable and resilient under node failures and network faults.

## Architecture Overview

```
               +-----------+
         +---->|  node-2   |<----+
         |     +-----------+     |
         |        ^   ^          |
+-----------+  <gossip>   <gossip>  +-----------+
|  node-1   |<--------------------->|  node-3   |
+-----------+  <gossip>   <gossip>  +-----------+
         |        v   v          |
         |     +-----------+     |
         +---->|  node-4   |<----+
               +-----------+
                    ^
                    |
               +-----------+
               |  node-5   |
               +-----------+
```

## Quick Start

```bash
make docker-up
```

## Submit a Task

```bash
grpcurl -plaintext -d '{"task_id":"task-1","node_id":"node-1","payload":"aGVsbG8=","ttl_seconds":30}' localhost:50051 task.TaskService/SubmitTask
```

## Run Tests

```bash
make test
make test-integration
```

## Config Reference
See `config/config.schema.yaml` for all available keys and defaults.

## Fault Injection
See scripts in `test/scripts/` for delay, loss, partition, restore, and node kill helpers.
