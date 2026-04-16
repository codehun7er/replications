# Demo Scenarios

## Setup — Single-Leader (HW2 scenarios)

```bash
./gradlew runNode --args='--nodeId node-a --host 127.0.0.1 --port 9001'
./gradlew runNode --args='--nodeId node-b --host 127.0.0.1 --port 9002'
./gradlew runNode --args='--nodeId node-c --host 127.0.0.1 --port 9003'
```

```bash
./gradlew runController
```

```text
addNode node-a 127.0.0.1 9001
addNode node-b 127.0.0.1 9002
addNode node-c 127.0.0.1 9003
setLeader node-a
listNodes
```

### 1 — follower rejects write

```text
put key1 value1 --target node-b
```

Expected: `ERROR NOT_LEADER leaderNodeId=node-a`

### 2 — async lag + stale read

```text
setReplication async
setRF 3
setReplicationDelayMs 800 1200
put lagKey lagValue --target node-a
get lagKey --target node-b
```

Expected: value may be null (stale). Wait 2 seconds and retry:

```text
get lagKey --target node-b
```

Expected: `OK value=lagValue`

### 3 — sync + RF

```text
setReplicationDelayMs 0 0
setReplication sync
setRF 3
put syncKey syncValue --target node-a
```

Expected: `OK` (both followers alive)

Stop `node-c`, then:

```text
setRF 3
put syncKey2 syncValue2 --target node-a
```

Expected: `ERROR NOT_ENOUGH_REPLICAS` (need 2 followers, only 1 alive)

```text
setRF 2
put syncKey3 syncValue3 --target node-a
```

Expected: `OK` (need 1 follower, node-b alive)

### 4 — semi-sync

```text
setRF 3
setReplication semi-sync
setSemiSyncAcks 1
setReplicationDelayMs 800 1200
put semiKey semiValue --target node-a
get semiKey --target node-c
```

Expected: `OK` fast (after 1 ACK). node-c may show stale read initially.

---

## Setup — Multi-Leader (HW3 scenarios)

Start 10 nodes:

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

```bash
./gradlew runController
```

Register all nodes:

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
listNodes
```

### Scenario 1 — conflict on one key (LWW)

Set delay so both leaders write before replication arrives:

```text
setReplicationDelayMs 1000 2000
put conflict-key value-from-L1 --target L1
put conflict-key value-from-L2 --target L2
```

Both return `OK`. Check divergence immediately:

```text
getAll conflict-key
```

Expected: L1 and L2 show different values. After waiting 3-5 seconds for replication:

```text
getAll conflict-key
```

Expected: all nodes converge to the same value. The winner is determined by LWW:
higher lamport wins, if equal — lexicographically higher nodeId wins.

### Scenario 2 — replication lag and stale read

```text
setReplicationDelayMs 1000 2000
put fresh-key fresh-value --target L1
get fresh-key --target F5
```

Expected: F5 may return null (hasn't received replication yet).

Wait 3 seconds:

```text
get fresh-key --target F5
```

Expected: `OK value=fresh-value` with version info.

### Scenario 3 — mesh vs ring

Test with mesh (default):

```text
setTopology mesh
setReplicationDelayMs 200 400
put mesh-key mesh-value --target L1
```

Wait 1 second, check convergence:

```text
getAll mesh-key
```

Expected: all nodes have the value quickly.

Switch to ring:

```text
setTopology ring
put ring-key ring-value --target L1
```

Wait 1 second:

```text
getAll ring-key
```

Expected: some nodes may still not have the value (message travels hop-by-hop). Wait longer:

```text
getAll ring-key
```

Expected: eventually all converge, but slower than mesh.

### Scenario 4 — star as bottleneck / single point of failure

```text
setTopology star
setStarCenter L1
setReplicationDelayMs 0 0
put star-key star-value --target L2
```

Wait 1 second:

```text
getAll star-key
```

Expected: all nodes have the value (routed through L1 center).

Now stop L1 (the star center), then:

```text
put star-key2 star-value2 --target L2
```

Wait 2 seconds:

```text
getAll star-key2
```

Expected: only L2 (and possibly its followers) have the value. Other leaders/followers do NOT get it because the center is down.

### Scenario 5 — ring breaks on node failure

```text
setTopology ring
setReplicationDelayMs 0 0
```

Observe ring order with `listNodes` (sorted by nodeId).

Stop one node in the middle of the ring (e.g., stop L2). Then:

```text
put ring-break-key ring-break-value --target L1
```

Wait 3 seconds:

```text
getAll ring-break-key
```

Expected: nodes **after** L2 in the ring do NOT receive the value, because L2 is down and the chain is broken. Nodes before L2 may have it.

Fix by updating membership:

```text
removeNode L2
```

Now the ring is rebuilt without L2. New writes propagate correctly.

---

## Setup — Leaderless (HW4 scenarios)

Start seven nodes (`5` home replicas + `2` spare nodes) and a controller.

```bash
./gradlew runNode --args='--nodeId h1 --host 127.0.0.1 --port 9001'
./gradlew runNode --args='--nodeId h2 --host 127.0.0.1 --port 9002'
./gradlew runNode --args='--nodeId h3 --host 127.0.0.1 --port 9003'
./gradlew runNode --args='--nodeId h4 --host 127.0.0.1 --port 9004'
./gradlew runNode --args='--nodeId h5 --host 127.0.0.1 --port 9005'
./gradlew runNode --args='--nodeId s1 --host 127.0.0.1 --port 9006'
./gradlew runNode --args='--nodeId s2 --host 127.0.0.1 --port 9007'
```

```bash
./gradlew runController
```

```text
addNode h1 127.0.0.1 9001
addNode h2 127.0.0.1 9002
addNode h3 127.0.0.1 9003
addNode h4 127.0.0.1 9004
addNode h5 127.0.0.1 9005
addNode s1 127.0.0.1 9006
addNode s2 127.0.0.1 9007
setHomeReplicas h1 h2 h3 h4 h5
setSpareNodes s1 s2
setMode leaderless
setQuorum 3 3
setWriteQuorumMode strict
listNodes
```

### HW4-1 — strict quorum + stale read + async read-repair

```text
setReplicationDelayMs 400 400
put repair-key repair-value --target h1
get repair-key --target h3
```

Expected: the `GET` returns `OK value=repair-value` because `R=3` responses arrive before the 400 ms delay on the lagging home replicas elapses. Some home replicas still answer with `null` — those are picked up by async read-repair and flipped to the new version. Verify with:

```text
getAll repair-key
```

After another second every home replica shows `repair-value` thanks to read-repair.

### HW4-2 — sloppy quorum + hinted handoff lifecycle

Kill `h5` externally (`Ctrl+C` on its node process) so sloppy must recruit a spare.

```text
setQuorum 5 1
setWriteQuorumMode sloppy
put sloppy-key sloppy-value --target h1
```

Expected: `OK` — sloppy reached `W=5` by counting one ACK from a spare node. Inspect the spare's hint store:

```text
dumpHints --target s1
dumpHints --target s2
```

One of the spares holds exactly one hint for `intendedHome=h5`. Now restart `h5`, re-issue the cluster update (`addNode h5 ...` or simply re-run the same `listNodes`/`setHomeReplicas` sequence if the endpoint already exists), then trigger hinted handoff manually:

```text
runHintedHandoff
dumpHints --target s1
dumpHints --target s2
getAll sloppy-key
```

Expected: both spare hint stores are empty, and `h5` now reports `sloppy-value`.

### HW4-3 — cluster-wide anti-entropy convergence

```text
setWriteQuorumMode strict
setQuorum 3 3
setReplicationDelayMs 0 0
put converge-key baseline --target h1
```

Force divergence by issuing the same key with a wildly higher version directly on `h2` (replace `<port>` with the actual `h2` port from `listNodes`). In practice this is simulated by the integration test `clusterWideAntiEntropyShouldConvergeDivergentHomeReplicas`; during a live demo the easier path is to wipe `h4` and compare Merkle roots before and after:

```text
showMerkleRoot h4
wipeNodeData h4
showMerkleRoot h4
```

The second root is the root of an empty store and differs from every other home replica. Run:

```text
showMerkleRoot h1
showMerkleRoot h2
showMerkleRoot h3
showMerkleRoot h5
runAntiEntropyCluster
showMerkleRoot h4
```

Expected: `h4`'s root now matches the other home replicas.

### HW4-4 — recovery of a wiped home replica

```text
put recovery-key-0 value-0 --target h1
put recovery-key-1 value-1 --target h1
put recovery-key-2 value-2 --target h1
getAll recovery-key-0
wipeNodeData h3
dump --target h3
runAntiEntropyCluster
dump --target h3
```

Expected: the first `dump --target h3` is empty after the wipe, and the final `dump --target h3` contains all three keys. This exercises the same Merkle-based pull-merge-push path as Scenario HW4-3 but shows a complete recovery from scratch.

### HW4-5 — smoke check of legacy modes

Switch between single-leader and multi-leader to confirm HW#2/#3 are still functional after the HW#4 changes:

```text
setMode single
setLeader h1
put smoke-single smoke-single-value
get smoke-single
setMode multi
setLeaders h1 h2
setTopology mesh
put smoke-multi smoke-multi-value --target h1
get smoke-multi
```

Expected: every command returns `OK`. Switch back with `setMode leaderless` to resume HW#4 work.
