# Distributed In-Memory KV Store — Single-Leader, Multi-Leader & Leaderless Replication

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

Leaderless (7 nodes: 5 home replicas + 2 spare nodes):

```bash
./gradlew runNode --args='--nodeId h1 --host 127.0.0.1 --port 9001'
./gradlew runNode --args='--nodeId h2 --host 127.0.0.1 --port 9002'
./gradlew runNode --args='--nodeId h3 --host 127.0.0.1 --port 9003'
./gradlew runNode --args='--nodeId h4 --host 127.0.0.1 --port 9004'
./gradlew runNode --args='--nodeId h5 --host 127.0.0.1 --port 9005'
./gradlew runNode --args='--nodeId s1 --host 127.0.0.1 --port 9006'
./gradlew runNode --args='--nodeId s2 --host 127.0.0.1 --port 9007'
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
setMode single|multi|leaderless             (switch cluster mode)
setLeaders <nodeId1> <nodeId2> ...          (multi-leader: designate leaders, auto-assign followers)
setTopology mesh|ring|star                   (multi-leader: replication topology)
setStarCenter <nodeId>                       (star topology: set center node)
setHomeReplicas <id1> <id2> <id3> <id4> <id5>   (leaderless: pin the five home replicas)
setSpareNodes <id1> <id2>                        (leaderless: pin the two spare nodes)
setQuorum <W> <R>                                (leaderless: validates W+R>5)
setWriteQuorumMode strict|sloppy                 (leaderless: write-quorum semantics)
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

### Leaderless admin
```text
dumpHints [--target <nodeId>]               (show pending hints on a spare node)
runHintedHandoff [--target <nodeId>]        (manually drain hints to home replicas)
showMerkleRoot <nodeId>                      (hex-encoded Merkle root over the node's store)
wipeNodeData <nodeId>                        (erase all in-memory state to simulate a crash)
runAntiEntropyCluster                        (execute one cluster-wide anti-entropy pass)
```

### Benchmarks
```text
benchmark run                               (single-leader benchmarks)
benchmark multi                             (multi-leader benchmarks)
benchmark leaderless                        (leaderless benchmarks — see below)
```

## Architecture

### Processes
- **Node** (`NodeMain` / `NodeApplication`): TCP server, KV storage, replication handling
- **CLI / Controller** (`ControllerMain`): cluster management, sends commands to nodes

### Single-leader mode (`mode=single`)
One designated leader accepts all writes (`PUT`). Followers return `NOT_LEADER`. Leader replicates to followers via `REPL_PUT`. Supports async/sync/semi-sync replication with configurable RF.

### Multi-leader mode (`mode=multi`)
Multiple leaders (typically 4 out of 10 nodes) accept writes. Followers return `NOT_LEADER_FOR_WRITE`. Leaders replicate to other leaders via topology, then each leader replicates to its assigned followers. All replication is async.

### Leaderless mode (`mode=leaderless`)
There is no designated leader. **Any** node that receives a client request becomes the coordinator of that request. The cluster is pinned to exactly `5` home replicas and `2` spare nodes (`N = 5`). Writes and reads use **quorum** with configurable `W` and `R` constrained by the standard Dynamo rule `W + R > N`, which the CLI validates and surfaces as `INVALID_CONFIG` if violated.

- **Strict quorum** (`setWriteQuorumMode strict`): a write is only successful if at least `W` home replicas ACK. Spare nodes never contribute to the ack count.
- **Sloppy quorum** (`setWriteQuorumMode sloppy`): if home replicas are temporarily unreachable, the coordinator may route the shortfall to spare nodes as hints. The spare stores a `HintRecord` (key, value, version, intended-home) in a dedicated hint store — **hints are invisible to ordinary reads and never enter the Merkle tree**.
- **Async read-repair**: after every `GET`, the coordinator picks the winning version, replies to the client immediately, and asynchronously pushes the winning version to any home replica that answered with a stale value.
- **Hinted handoff**: delivery is manual only. When an unreachable home replica comes back, the operator runs `runHintedHandoff` and each spare drains the hints destined for that replica by re-sending them as ordinary `REPL_WRITE` messages.
- **Cluster-wide anti-entropy**: invoked explicitly via `runAntiEntropyCluster`. The service collects Merkle roots from every live home replica, pairs up neighbouring replicas (sorted by `nodeId`) whose roots differ, pulls the differing buckets, LWW-merges them in memory, and pushes the merged records back to both sides. The pass repeats at most 5 rounds or until every replica agrees.
- **Recovery**: `wipeNodeData <nodeId>` clears the main store, hint store, seen-operations registry and lamport clock on that node, simulating a total in-memory loss. A subsequent `runAntiEntropyCluster` repopulates the wiped home replica from the other live home replicas through the same Merkle-based diff path.

### Follower write behavior
- **Single mode**: returns `NOT_LEADER` with `leaderNodeId`
- **Multi mode**: returns `NOT_LEADER_FOR_WRITE` with `leaderNodeId` hint
- **Leaderless mode**: any node accepts writes and reads directly

### Key components
- `ReplicationCoordinator` (interface): entry point for every cluster mode
- `SingleLeaderReplicationCoordinator`: single-leader write path
- `MultiLeaderReplicationCoordinator`: multi-leader write path
- `LeaderlessReplicationCoordinator`: leaderless write/read path (strict + sloppy quorum, async read-repair)
- `HintStore` / `HintedHandoffService`: sloppy-quorum hint lifecycle on spare nodes
- `MerkleTreeBuilder` / `MerkleTree`: 16-bucket binary Merkle tree over the main store
- `ClusterAntiEntropyService`: pair-wise cluster-wide anti-entropy for HW#4 recovery
- `NodeDataWiper`: implements `wipeNodeData` — clears every in-memory data structure
- `ReplicationDelayInjector`: shared receiver-side delay hook used by every replication handler
- `TopologyRouter`: multi-leader topology forwarding
- `LamportClock`: logical clock for versioning
- `VersionedKeyValueStore`: LWW conflict resolution storage
- `SeenOperationRegistry`: deduplication by operationId (5-min TTL)
- `ReplicationRetryWorker`: retry pending replications (single-leader mode)

### Coordinator dispatch
Every client-facing handler (`ClientPutHandler`, `ClientGetHandler`, `ClientDumpHandler`, `ReplicationPutHandler`) looks up the active coordinator in a `Map<ClusterMode, ReplicationCoordinator>` kept on `NodeApplication`. Adding a new cluster mode is therefore a matter of registering one more implementation — handlers carry zero mode-specific branching.

### Replication delay injection (HW#4 §15)
`setReplicationDelayMs <min> <max>` is applied on the **receiver** side via `ReplicationDelayInjector` for every replication-flavoured message type (`REPL_PUT`, `REPL_WRITE`, `HINTED_HANDOFF_TRANSFER`, `MERKLE_RECORDS_TRANSFER`). A single utility class is used by every handler so all three homeworks share identical delay semantics.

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

Error codes: `NOT_LEADER`, `NOT_LEADER_FOR_WRITE`, `NOT_ENOUGH_REPLICAS`, `TIMEOUT`, `BAD_REQUEST`, `UNKNOWN_NODE`, `INVALID_MODE`, `INVALID_TOPOLOGY`, `INVALID_CONFIG`, `NODE_UNAVAILABLE`

### Leaderless-specific message types (HW#4)
`REPL_WRITE`, `REPL_WRITE_ACK`, `READ_QUERY`, `READ_RESPONSE`, `HINTED_HANDOFF_TRANSFER`, `HINTED_HANDOFF_ACK`, `MERKLE_ROOT_REQUEST`, `MERKLE_ROOT_RESPONSE`, `MERKLE_BUCKET_REQUEST`, `MERKLE_BUCKET_RESPONSE`, `MERKLE_RECORDS_TRANSFER`, `MERKLE_RECORDS_ACK`, `CLIENT_DUMP_HINTS`, `CLIENT_RUN_HINTED_HANDOFF`, `CLIENT_WIPE_DATA`, `CLIENT_RUN_ANTI_ENTROPY`.

### Merkle Tree (HW#4)
- Fixed `16` leaf buckets, `bucketIndex = Math.floorMod(key.hashCode(), 16)`.
- Leaf hash: `SHA-256` over the concatenation of every record in the bucket, serialised as `key ␟ value ␟ lamport ␟ nodeId ␞` (using ASCII unit-separator `\u001f` and record-separator `\u001e` so binary-safe values are allowed). Records are sorted by key before hashing.
- Internal nodes: ordered bottom-up `SHA-256(left || right)`. With 16 leaves this yields a four-level binary tree whose root is returned by `showMerkleRoot`.
- Hints, seen-operation ids and any spare-node auxiliary storage are **never** included.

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

## Benchmark — leaderless

Because a full 7-node leaderless cluster is tedious to orchestrate by hand, a dedicated driver spins up all seven nodes inside a single JVM, wires the controller state, runs the nine mandatory HW#4 scenarios, and tears everything down at the end:

```bash
./gradlew runLeaderlessBenchmarks \
    -Dbenchmark.totalOps=200000 \
    -Dbenchmark.keySpace=10000 \
    -Dbenchmark.threads=16
```

Every `-Dbenchmark.*` property is optional — the defaults match the HW#4 spec (`totalOps=200_000`, `keySpace=10_000`, `threads=16`). Lowering `totalOps` is useful for local smoke-runs while preserving the pipeline and all metrics.

The driver runs:
- **Part A (6 runs)**: strict quorum across `(W,R) ∈ {(3,3), (4,2), (5,1)}` × `putRatio ∈ {0.8, 0.2}`.
- **Part B (2 runs)**: strict vs sloppy at `W=3 R=3 putRatio=0.8` with one home replica temporarily pointed at `127.0.0.1:1` so every TCP attempt is instantly refused — this stresses the sloppy hint path without having to start/stop real node processes.
- **Part C (1 run)**: recovery — seeds the cluster, `wipeNodeData` on one home replica, runs `runAntiEntropyCluster`, records `nodeRecoveryTimeMs` and `antiEntropyRecoveredKeys`.

Generated files: `benchmarks/leaderless_results.csv` plus `leaderless_partA_throughput.png`, `leaderless_partA_p95.png`, `leaderless_partB_strict_vs_sloppy.png`, `leaderless_partC_recovery.png`.

Alternatively, if seven real node processes are already running and configured via `setHomeReplicas` / `setSpareNodes` / `setQuorum`, the controller CLI exposes the same runner via `benchmark leaderless`.
