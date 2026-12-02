# D²OS - Decentralized Distributed Orchestration System

[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Docker Compose](https://img.shields.io/badge/Docker%20Compose-v2-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![gRPC](https://img.shields.io/badge/API-gRPC%20%2B%20HTTP-4A90E2)](https://grpc.io/)

**D²OS is a Go-based distributed task orchestration system for exploring peer membership, task ownership, and recovery in a changing cluster.** It combines gossip and anti-entropy, adaptive failure detection, Raft-backed membership transitions, and a consistent-hash ring. A live web dashboard makes cluster health and workload movement visible.

> D²OS is a development and demonstration project. Review the security and implementation notes below before using it outside a trusted local environment.

## Contents

- [Capabilities](#capabilities)
- [Architecture](#architecture)
- [Requirements](#requirements)
- [Quick start](#quick-start-with-docker-compose)
- [Dashboard and cluster operations](#dashboard-and-cluster-operations)
- [Submit workloads](#submit-workloads)
- [HTTP API](#http-api)
- [gRPC API](#grpc-api)
- [Configuration](#configuration)
- [Local five-node cluster](#run-a-local-five-node-cluster)
- [Build and test](#build-and-test)
- [Fault-injection helpers](#fault-injection-helpers)
- [Repository layout](#repository-layout)
- [Scope and security](#current-scope-and-security-notes)

## Capabilities

- **Peer membership:** gossip and periodic anti-entropy disseminate membership state.
- **Adaptive failure detection:** a phi-accrual detector tracks heartbeat behavior and reports nodes as alive, suspected, or dead.
- **Membership transitions:** membership changes are proposed through the Raft integration.
- **Task ownership:** a consistent-hash ring selects each task owner; virtual nodes and leases help manage ownership as membership changes.
- **Recovery and reassignment:** task records are replicated to peers and can be restored when nodes leave or become unavailable.
- **Live dashboard:** inspect node health, per-node workload counts, ring positions, recent events, and workload transfers.
- **Node management:** add ready workers, remove workers from active membership, and rejoin recovered nodes. The dashboard enforces **3-10 active nodes**.
- **Batch workload composer:** submit 10, 50, or 100 tasks, or choose a custom quantity up to 500.

## Architecture

Docker Compose starts ten worker containers. Nodes 1-5 form the initial cluster; nodes 6-10 are available as workers that can be added from the dashboard.

~~~text
              Initial cluster (nodes 1-5)
   +------------------------------------------------+
   |                                                |
   |  +--------+  gossip / anti-entropy  +--------+ |
   +->| node-1 |<----------------------->| node-2 |-+
      +--------+                          +--------+
          ^                                    ^
          |                                    |
      +--------+       membership/tasks    +--------+
      | node-3 |<------------------------->| node-4 |
      +--------+                            +--------+
                       +--------+
                       | node-5 |
                       +--------+

             Ready worker pool: node-6 ... node-10
           Added to task membership from the UI
~~~

1. Nodes load their identity, ports, and configured peers.
2. Gossip and anti-entropy disseminate membership information.
3. The failure detector evaluates peer health from heartbeat observations.
4. Membership and task ownership are reflected in the hash ring.
5. Tasks are assigned to an owner and replicated to peers.
6. The dashboard reads cluster, task, and event data from the node HTTP API.

**Raft scope:** nodes 1-5 are the configured initial Raft peer set. Nodes 6-10 can join task membership as workers, but the current node-management implementation does not add them as voters to that Raft group; each optional worker starts with its own single-node Raft state.

## Requirements

For the recommended Docker workflow:

- Docker Desktop with Docker Compose v2, or Docker Engine with the Compose plugin.
- A browser.
- Optional: [grpcurl](https://github.com/fullstorydev/grpcurl) for host-side gRPC calls.

For local Go development:

- Go 1.22 or newer.
- GNU Make for Makefile shortcuts. On Windows, use WSL or Git Bash for Make targets; Docker Compose commands work in PowerShell.

## Quick start with Docker Compose

In the repository root (the directory containing **docker-compose.yaml**), start the cluster:

~~~powershell
docker compose up --build -d
docker compose ps
~~~

Wait for the containers to show as running, then open:

- **Node 1 dashboard:** [http://localhost:28080](http://localhost:28080)
- **Node 2 dashboard:** [http://localhost:18081](http://localhost:18081)

Follow node 1 logs:

~~~powershell
docker compose logs -f d2os-node-1
~~~

Stop the stack:

~~~powershell
docker compose down
~~~

All ten containers start. The initial active membership is nodes 1-5; workers 6-10 are ready for the dashboard's **Add a node** action.

### Published host ports

| Node | Service | Container port | Host port |
| --- | --- | ---: | ---: |
| node-1 | gRPC | 50051 | 25051 |
| node-1 | Prometheus metrics | 9090 | 29090 |
| node-1 | Dashboard and HTTP API | 8080 | 28080 |
| node-2 | gRPC | 50051 | 25052 |
| node-2 | Prometheus metrics | 9090 | 19091 |
| node-2 | Dashboard and HTTP API | 8080 | 18081 |
| node-3 through node-10 | Internal traffic | 50051 / 9090 / 8080 | Not published |

Containers communicate over the Compose network using service addresses such as **d2os-node-1:50051**. From the host, use published ports such as **localhost:25051**.

## Dashboard and cluster operations

The dashboard includes a node roster, topology and table views, workload ownership and animated transfer paths, a batch composer, node management, and a recent event stream.

### Add a node

Enter a display name in **Add a node** and submit it. Names may contain spaces. D²OS selects the next ready worker and assigns its internal node ID; no gRPC address is needed.

Ensure the workers are running:

~~~powershell
docker compose up -d
~~~

There can be up to ten active nodes. Adding a node fails if no ready worker is reachable or the cluster has reached the limit.

### Remove and rejoin a node

Use **Remove** in the roster to remove a node from active task membership. At least three active nodes must remain. Removing a node does **not** stop its Docker container.

Use **Rejoin** for a running, reachable node marked left, dead, or suspected. Rejoining restores task records from available replicas and updates ownership against the current ring.

## Submit workloads

### Dashboard batch composer

Provide a workload ID or batch prefix and payload, then choose a quantity:

- Presets: 10, 50, or 100.
- Custom sizes: 1, 10, 50, 100, 250, or 500.

The dashboard generates a unique ID per task, submits with bounded parallelism, and reports progress and owner distribution. The HTTP API accepts one task per request; batching is coordinated by the dashboard.

### HTTP example

PowerShell:

~~~powershell
$body = @{ task_id = "task-1"; payload = "hello from D²OS" } | ConvertTo-Json
Invoke-RestMethod -Uri "http://localhost:28080/api/tasks" -Method Post -ContentType "application/json" -Body $body
~~~

The response includes task ID, owner node ID, lease expiry, and nonce. The HTTP payload is a UTF-8 string.

### gRPC example

The server enables reflection for grpcurl. Install grpcurl separately and call node 1 through its published host port, **25051**:

~~~bash
grpcurl -plaintext -d '{"task_id":"task-1","node_id":"node-1","payload":"aGVsbG8=","ttl_seconds":30}' localhost:25051 task.TaskService/SubmitTask
~~~

In protobuf, **payload** is bytes, represented as base64 by grpcurl. **aGVsbG8=** decodes to **hello**. The **-plaintext** option matches the current local setup, which does not configure TLS.

Get cluster state:

~~~bash
grpcurl -plaintext -d '{"node_id":"cli"}' localhost:25051 task.TaskService/GetClusterState
~~~

## HTTP API

The dashboard and HTTP API use the same port.

| Method | Path | Purpose |
| --- | --- | --- |
| GET | / | Dashboard |
| GET | /api/cluster | Node membership, status, phi value, task count, and ring position |
| GET | /api/events | Recent cluster events |
| GET | /api/tasks | Task ownership across reachable peers |
| POST | /api/tasks | Submit one task using task_id and payload |
| POST | /api/nodes | Add or rejoin a worker |
| DELETE | /api/nodes/{node_id} | Remove a node from active membership |

Add a worker:

~~~powershell
$body = @{ display_name = "Batch Worker" } | ConvertTo-Json
Invoke-RestMethod -Uri "http://localhost:28080/api/nodes" -Method Post -ContentType "application/json" -Body $body
~~~

Rejoin a known worker:

~~~powershell
$body = @{ node_id = "node-6"; force = $true } | ConvertTo-Json
Invoke-RestMethod -Uri "http://localhost:28080/api/nodes" -Method Post -ContentType "application/json" -Body $body
~~~

Remove a worker from membership:

~~~powershell
Invoke-RestMethod -Uri "http://localhost:28080/api/nodes/node-6" -Method Delete
~~~

## gRPC API

Protocol definitions are in **proto/**.

| Service | RPCs |
| --- | --- |
| TaskService | SubmitTask, TransferTask, GetClusterState |
| MembershipService | CommitMembership, SendRaft |
| GossipService | ExchangeState, AntiEntropy |

The server registers gRPC reflection, so grpcurl can inspect services without a separate descriptor file.

## Configuration

The schema and defaults are documented in **config/config.schema.yaml**. Compose mounts **config/node1.yaml** through **config/node10.yaml** into the containers as **/config.yaml**.

| Key | Purpose | Example default |
| --- | --- | --- |
| node.id | Unique process identity | node-1 |
| node.address | gRPC listen address | 0.0.0.0:50051 |
| node.peers | Bootstrap peer addresses | d2os-node-2:50051, ... |
| gossip.interval | Gossip round interval | 500ms |
| gossip.fanout | Peers contacted per round | 3 |
| gossip.antientropy_interval | Full-state reconciliation interval | 10s |
| gossip.dedup_window | Message deduplication window | 5 |
| failure_detector.window_size | Heartbeat sample window | 20 |
| failure_detector.base_threshold | Minimum suspicion threshold | 8.0 |
| failure_detector.sensitivity_k | Adaptive threshold sensitivity | 1.0 |
| hash_ring.virtual_nodes | Virtual replicas per physical node | 150 |
| hash_ring.load_threshold | Ring load threshold | 0.8 |
| lease.ttl | Task lease lifetime | 30s |
| lease.clock_skew_tolerance | Expiry clock tolerance | 500ms |
| raft.heartbeat_tick | Raft heartbeat tick setting | 1 |
| raft.election_timeout_ticks | Raft election timeout setting | 10 |
| ports.grpc | gRPC listener | 50051 |
| ports.metrics | Prometheus metrics listener | 9090 |
| ports.dashboard | Dashboard and HTTP API | 8080 |
| log.level | Log verbosity | info |

Durations use Go syntax such as **500ms**, **10s**, and **30s**. Recreate a Compose service after changing its mounted configuration.

## Run a local five-node cluster

The **run/node1/** through **run/node5/** directories contain host-local configurations using gRPC ports 50051-50055 and dashboard ports 8080-8084. Start one process per node in five separate terminals from the repository root.

Terminal 1:

~~~powershell
Set-Location ./run/node1
go run ../../cmd/node
~~~

Terminal 2:

~~~powershell
Set-Location ./run/node2
go run ../../cmd/node
~~~

Repeat in separate terminals for **node3**, **node4**, and **node5**, using each matching directory. Node 1's dashboard is at [http://localhost:8080](http://localhost:8080). Stop each process with **Ctrl+C**.

## Build and test

Build the node executable:

~~~powershell
New-Item -ItemType Directory -Force bin | Out-Null
go build -o bin/d2os.exe ./cmd/node
~~~

Unit and package tests:

~~~bash
go test -race -cover ./internal/... ./pkg/...
~~~

Integration tests (requires a working Docker daemon):

~~~bash
go test -tags=integration -race ./test/...
~~~

The Makefile also provides shortcuts when GNU Make is installed:

~~~bash
make build
make test
make test-integration
make lint
make fmt-check
~~~

Generate Go code from the protobuf definitions with **protoc** and the Go protobuf plugins installed:

~~~bash
make proto
~~~

## Fault-injection helpers

Scripts in **test/scripts/** cover delay, packet loss, partitions, restoring network rules, and stopping a node. Run them from Git Bash, WSL, or another Bash shell:

~~~bash
bash test/scripts/inject_delay.sh node-3 200
bash test/scripts/inject_loss.sh node-3 5
bash test/scripts/inject_partition.sh node-2 node-3
bash test/scripts/restore_network.sh node-3
bash test/scripts/kill_node.sh node-3
~~~

**Container-tool requirement:** delay, loss, partition, and restore scripts invoke **tc** or **iptables** inside the node container. The production image uses **scratch** and does not contain those tools. These network experiments need a diagnostic image that includes them. The kill-node helper uses Docker to stop the selected container.

## Repository layout

~~~text
.
├── cmd/
│   ├── node/                 # Node process
│   └── testclient/           # gRPC example client
├── config/                   # Compose node configs and schema
├── dashboard/                # Embedded dashboard
├── gen/                      # Generated protobuf Go packages
├── internal/
│   ├── apihandler/           # HTTP API and node management
│   ├── eventstore/           # Recent in-memory events
│   ├── failuredetector/      # Phi-accrual detector
│   ├── gossip/               # Gossip and anti-entropy
│   ├── grpchandlers/         # gRPC service handlers
│   ├── membership/           # Membership state and transitions
│   ├── metrics/              # Prometheus metrics
│   ├── raft/                 # Raft wrapper and transport
│   └── taskmanager/          # Task leases, ownership, and replicas
├── pkg/hash/                 # Consistent-hash ring
├── proto/                    # Protobuf service definitions
├── run/                      # Host-local configs in node1 through node5
├── test/                     # Unit and integration tests
├── test/scripts/             # Fault-injection helpers
├── docker-compose.yaml       # Ten-node Docker cluster
├── Dockerfile                # Multi-stage Go image build
├── Makefile                  # Build, test, lint, and Compose shortcuts
└── config.yaml               # Default process configuration
~~~

## Current scope and security notes

- **Local development only:** the current gRPC transport uses plaintext credentials and the HTTP API has no authentication. Do not expose these ports to an untrusted network.
- **In-memory state:** task records, leases, and recent events are held in process memory. Replication between live nodes is not a durable database or persistent backup; a full cluster shutdown can lose runtime state.
- **Optional worker Raft membership:** nodes 6-10 can join task membership, but are not dynamically added as voters to the initial nodes 1-5 Raft group.
- **Fault injection:** supplied network scripts need tools absent from the current scratch-based image; use a diagnostic image for those scenarios.

## Contributing

Bug reports and pull requests are welcome. When changing cluster behavior, include or update tests for membership, failure handling, task ownership, or API behavior. Keep README examples aligned with the checked-in configuration.

## License

No **LICENSE** file is present in this checkout. Add a license file before redistributing the project under a specific license.
