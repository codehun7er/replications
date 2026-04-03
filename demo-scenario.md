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
