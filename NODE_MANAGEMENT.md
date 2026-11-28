# Node Management

The dashboard's **Manage Nodes** panel lets you add a running task worker and remove a worker from task membership. The API enforces a minimum of 3 active nodes and a maximum of 10.

## Start an optional worker

The Compose setup starts worker containers 1–10. Only the first five are part of the initial dashboard membership; workers 6–10 stay ready until you add them from the dashboard.

```powershell
docker compose up --build -d
```

In **Manage Nodes**, enter any unused display name, including spaces, and click **Add Node**. The dashboard selects the next ready worker and assigns its internal node ID automatically. You do not need to enter an address.

The dashboard selects from the ready Compose workers `node-1` through `node-10`, for a maximum of 10 active nodes.

Previously, workers 6–10 were behind the `extra-nodes` Compose profile, so a normal `docker compose up` did not start `node-7`; the add form also required its internal address. The profile requirement is removed, and the allocator now probes each free worker slot and uses the next reachable one.

## Remove a worker

Use **Remove** in the node table. This marks the node as having left task membership, removes it from the active hash ring, and reassigns its workloads across the remaining ring; it does not stop its container. Stop a removed optional worker separately:

```powershell
docker compose stop d2os-node-6
```

The node serving the dashboard can also leave task membership; its dashboard stays available so you can continue managing the remaining nodes.

## Rejoin a removed or recovered node

Use **Rejoin** beside a node marked `left`, `dead`, or `suspected`. The node must be running and reachable first. Use **Sync** on an active node after restarting it to restore its ownership state from cluster replicas. Rejoining restores missing task records, then redistributes workloads according to the updated ring. The topology shows the source and destination for each workload transfer.

Leave at least 3 active nodes in the dashboard. The API rejects removals that would cross that minimum.

## Raft scope

The existing Raft peer set is bootstrapped when each process starts. Optional nodes run as task workers with their own single-node Raft state. Adding one updates the main cluster's task membership, but does not add it as a voter to the existing Raft group.
