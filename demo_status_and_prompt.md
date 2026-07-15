# D2OS Demo Status + Claude Sonnet Prompt

## What I am trying to do

I am preparing a live demo for my mentor to show:

- a 5-node D2OS cluster running in Docker
- real-time dashboard updates (cluster nodes, phi, task counts, event log)
- task submission and task ownership
- fault tolerance: stop a node, see it become dead, and see tasks reassigned

## Current problem (blocked)

When I stop a node (for example: `docker stop d2os-node-2`):

- the node stays in `NODE_SUSPECTED` even after 1 minute
- it does not transition to `NODE_DEAD`
- I do not see `TASK_REASSIGN` events
- tasks are not reassigned to other nodes

This blocks the main demo point (fault tolerance with reassignment).

## Environment

- Windows host
- Docker compose running 5 containers
- node-1 dashboard: http://localhost:28080
- node-2 dashboard: http://localhost:18081

## How to reproduce the issue

1. Start the cluster:
   - `docker compose down`
   - `docker compose up --build -d`

2. Open dashboards:
   - http://localhost:28080
   - http://localhost:18081

3. Submit tasks from the dashboard (or CLI) so node-2 owns tasks

4. Stop node-2:
   - `docker stop d2os-node-2`

5. Wait 60+ seconds

Expected:

- NODE_SUSPECTED -> NODE_DEAD
- TASK_REASSIGN

Actual:

- Only NODE_SUSPECTED; no DEAD; no reassignment

## Changes made so far (important)

### Dashboard UI

- Redesigned look and layout
- Added Submit Task panel
- Added automatic retry for task submission
- Added event type styles (NODE_JOIN, NODE_LEAVE, NODE_SUSPECTED, NODE_RECOVERED, TASK_SUBMIT)

### API / Event Log

- /api/events now aggregates events from peers and dedupes them
- /api/events supports self_only query for peer fetch

### Membership / Failure handling

- Added ForceJoin on startup so a restarted node re-joins
- Added self JOIN retry on startup
- Status aggregation treats reachable peers as alive
- Added NODE_SUSPECTED and NODE_RECOVERED events from detector
- Added DEAD fallback after long suspicion if raft commit does not complete

### Task submission and reassignment

- /api/tasks now forwards to the owner via gRPC if local node is not owner
- task manager now stores a backup lease when non-owner submit happens
- TaskCount now counts only self-owned tasks

### Docker

- node-2 now exposes ports (50052, 19091, 18081) so its dashboard works when node-1 is down

## Files touched

- dashboard/index.html
- internal/apihandler/handler.go
- internal/taskmanager/manager.go
- internal/membership/manager.go
- cmd/node/main.go
- docker-compose.yaml

## What I need fixed

- Ensure a stopped node transitions to NODE_DEAD reliably
- Ensure TASK_REASSIGN happens when a node is dead
- Ensure event log updates correctly on both node-1 and node-2 dashboards

## Demo steps (when fixed)

1. Start cluster:
   - `docker compose down`
   - `docker compose up --build -d`
2. Open dashboards:
   - node-1: http://localhost:28080
   - node-2: http://localhost:18081
3. Submit tasks from node-2 dashboard (or CLI) so node-2 owns tasks
4. Stop node-2:
   - `docker stop d2os-node-2`
5. Watch dashboard (node-1):
   - NODE_SUSPECTED -> NODE_DEAD
   - TASK_REASSIGN appears
   - task counts shift to other nodes
6. Restart node-2:
   - `docker start d2os-node-2`
   - node becomes alive again

Recommended (full cluster via Docker)
docker compose up --build -d
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
Stop it:
docker compose down
Local run (single node, no Docker)
go run .\cmd\node
This uses root config.yaml (already present).
Local run (5 nodes on your machine)
Because code loads only .\config.yaml, run each node in its own folder copy:

# from repo root

New-Item -ItemType Directory -Force .\run\node1,.\run\node2,.\run\node3,.\run\node4,.\run\node5 | Out-Null
Copy-Item .\d2os.exe .\run\node1\ ; Copy-Item .\config\node1.yaml .\run\node1\config.yaml
Copy-Item .\d2os.exe .\run\node2\ ; Copy-Item .\config\node2.yaml .\run\node2\config.yaml
Copy-Item .\d2os.exe .\run\node3\ ; Copy-Item .\config\node3.yaml .\run\node3\config.yaml
Copy-Item .\d2os.exe .\run\node4\ ; Copy-Item .\config\node4.yaml .\run\node4\config.yaml
Copy-Item .\d2os.exe .\run\node5\ ; Copy-Item .\config\node5.yaml .\run\node5\config.yaml
Open 5 terminals, then run one per terminal:
cd C:\Users\USER\Desktop\only\d2os\run\node1 ; .\d2os.exe
cd C:\Users\USER\Desktop\only\d2os\run\node2 ; .\d2os.exe
cd C:\Users\USER\Desktop\only\d2os\run\node3 ; .\d2os.exe
cd C:\Users\USER\Desktop\only\d2os\run\node4 ; .\d2os.exe
cd C:\Users\USER\Desktop\only\d2os\run\node5 ; .\d2os.exe
Test a gRPC request (after node1 is up)
.\grpcurl.exe -plaintext -d "{\"task_id\":\"task-1\",\"node_id\":\"node-1\",\"payload\":

## Claude Sonnet prompt

You are Claude Sonnet. You are debugging a Go D2OS cluster. The issue: when a node is stopped, it stays in NODE_SUSPECTED and never becomes NODE_DEAD, so TASK_REASSIGN never fires. Find why the DEAD commit does not occur or is not applied. Provide the minimal code fix with exact file paths and edits. Also verify event log behavior in /api/events and ensure events propagate to both dashboards. Assume Docker compose with 5 nodes and node-1 exposes the main ports. Output:

1. root cause explanation
2. exact code changes
3. how to verify the fix
