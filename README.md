# Distributed In-Memory KV Store — Single-Leader & Multi-Leader Replication

## Build

```bash
./gradlew clean build
```

## Run nodes

Single-leader (3 nodes):

```bash
./gradlew runNode --args='--nodeId node-a --host 127.0.0.1 --port 9001'
./gradlew runNode --args='--nodeId node-b --host 127.0.0.1 --port 9002'
./gradlew runNode --args='--nodeId node-c --host 127.0.0.1 --port 9003'
```

Multi-leader (10 nodes: 4 leaders + 6 followers):

```bash
./gradlew runNode --args='--nodeId L1 --host 127.0.0.1 --port 9001'
./gradlew runNode --args='--nodeId L2 --host 127.0.0.1 --port 9002'
./gradlew runNode --args='--nodeId L3 --host 127.0.0.1 --port 9003'
./gradlew runNode --args='--nodeId L4 --host 127.0.0.1 --port 9004'
./gradlew runNode --args='--nodeId F1 --host 127.0.0.1 --port 9005'
./gradlew runNode --args='--nodeId F2 --host 127.0.0.1 --port 9006'
./gradlew runNode --args='--nodeId F3 --host 127.0.0.1 --port 9007'
./gradlew runNode --args='--nodeId F4 --host 127.0.0.1 --port 9008'
./gradlew runNode --args='--nodeId F5 --host 127.0.0.1 --port 9009'
./gradlew runNode --args='--nodeId F6 --host 127.0.0.1 --port 9010'
```

## Run controller CLI

```bash
./gradlew runController
```

## Controller commands

### Cluster management
```text
addNode <nodeId> <host> <port>
removeNode <nodeId>
listNodes
setLeader <nodeId>                          (single-leader mode)
setMode single|multi                        (switch cluster mode)
setLeaders <nodeId1> <nodeId2> ...          (multi-leader: designate leaders, auto-assign followers)
setTopology mesh|ring|star                   (multi-leader: replication topology)
setStarCenter <nodeId>                       (star topology: set center node)
```

### Replication config (single-leader mode)
```text
setReplication async|semi-sync|sync
setRF <int>
setSemiSyncAcks <int>
setReplicationDelayMs <min> <max>
```

### Data operations
```text
put <key> <value> [--target <nodeId>] [--client <clientId>]
get <key> [--target <nodeId>] [--client <clientId>]
dump [--target <nodeId>]
getAll <key>                                (query all nodes for a key, shows value + version)
clusterDump                                 (dump all nodes' state)
```

### Benchmarks
```text
benchmark run                               (single-leader benchmarks)
benchmark multi                             (multi-leader benchmarks)
```

## Architecture

### Processes
- **Node** (`NodeMain` / `NodeApplication`): TCP server, KV storage, replication handling
- **CLI / Controller** (`ControllerMain`): cluster management, sends commands to nodes

### Single-leader mode (`mode=single`)
One designated leader accepts all writes (`PUT`). Followers return `NOT_LEADER`. Leader replicates to followers via `REPL_PUT`. Supports async/sync/semi-sync replication with configurable RF.

### Multi-leader mode (`mode=multi`)
Multiple leaders (typically 4 out of 10 nodes) accept writes. Followers return `NOT_LEADER_FOR_WRITE`. Leaders replicate to other leaders via topology, then each leader replicates to its assigned followers. All replication is async.

### Follower write behavior
- **Single mode**: returns `NOT_LEADER` with `leaderNodeId`
- **Multi mode**: returns `NOT_LEADER_FOR_WRITE` with `leaderNodeId` hint

### Key components
- `ReplicationCoordinator`: single-leader write path
- `MultiLeaderReplicationCoordinator`: multi-leader write path
- `TopologyRouter`: determines forwarding targets per topology
- `LamportClock`: logical clock for versioning
- `VersionedKeyValueStore`: LWW conflict resolution storage
- `SeenOperationRegistry`: deduplication by operationId (5-min TTL)
- `ReplicationRetryWorker`: retry pending replications (single-leader mode)

## Lamport Clock

Each node maintains a local counter `L`:
- **Local PUT on leader**: `L = L + 1`, version = `(L, nodeId)`
- **Receiving REPL_PUT** with remote lamport `R`: `L = max(L, R) + 1`

The stored value preserves the **original version** from the writing leader, not the receiver's updated clock.

## Version comparison (LWW)

Versions are compared deterministically on all nodes:
1. Higher `lamport` wins
2. If `lamport` equal, lexicographically higher `nodeId` wins

This ensures **eventual consistency**: after replication completes, all nodes converge to the same value for each key.

## Replication topologies (multi-leader mode)

### Mesh
Leader sends `REPL_PUT` to **all other nodes**. Each node that sees the operation for the first time forwards it to all others except the sender. Deduplication prevents infinite loops.
- **Pro**: fastest convergence
- **Con**: O(N²) messages

### Ring
Nodes form a logical ring sorted by nodeId. Each node forwards `REPL_PUT` only to its **next neighbor**. Message travels the full ring.
- **Pro**: minimal messages (O(N))
- **Con**: slow convergence (up to N-1 hops), breaks if a node goes down without `removeNode`

### Star
One designated center node. Non-center nodes send to center; center forwards to all others.
- **Pro**: simple, predictable routing
- **Con**: center is a bottleneck and single point of failure

Topology forwarding applies to **leader-to-leader** replication. Each leader also directly replicates to its **assigned followers** regardless of topology.

## Protocol

Transport: TCP sockets, JSON Lines format (one JSON per line, `\n` terminated).

### Client requests
Required fields: `requestId`, `clientId`, `type` (`CLIENT_PUT`, `CLIENT_GET`, `CLIENT_DUMP`)

### Replication messages
Required fields: `operationId`, `originNodeId`, `sourceNodeId`, `operationType` (`PUT`), `key`, `value`, `version` (with `lamport` and `nodeId`)

### Responses
Fields: `requestId`, `status` (`OK`/`ERROR`), `errorCode`, `errorMessage`

Error codes: `NOT_LEADER`, `NOT_LEADER_FOR_WRITE`, `NOT_ENOUGH_REPLICAS`, `TIMEOUT`, `BAD_REQUEST`, `UNKNOWN_NODE`, `INVALID_MODE`, `INVALID_TOPOLOGY`, `INVALID_CONFIG`

## Benchmark — single-leader

Start 3 nodes, then in CLI:
```text
addNode node-a 127.0.0.1 9001
addNode node-b 127.0.0.1 9002
addNode node-c 127.0.0.1 9003
setLeader node-a
benchmark run
```

## Benchmark — multi-leader

Start 10 nodes (L1-L4, F1-F6), then in CLI:
```text
addNode L1 127.0.0.1 9001
addNode L2 127.0.0.1 9002
addNode L3 127.0.0.1 9003
addNode L4 127.0.0.1 9004
addNode F1 127.0.0.1 9005
addNode F2 127.0.0.1 9006
addNode F3 127.0.0.1 9007
addNode F4 127.0.0.1 9008
addNode F5 127.0.0.1 9009
addNode F6 127.0.0.1 9010
setLeaders L1 L2 L3 L4
setMode multi
setTopology mesh
benchmark multi
```

Generated files: `benchmarks/multi_leader_results.csv` and charts.
