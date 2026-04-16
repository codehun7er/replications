# Benchmark Report

## Setup

- Cluster: 3 nodes (`node-a`, `node-b`, `node-c`)
- Threads: `16`
- Operations per run: `4000`
- Replication delay during benchmarks: `0 ms` (required by homework)
- Results source: `benchmarks/results.csv`

Benchmark command from controller CLI:

```text
benchmark run
```

## Required Scenarios Coverage

- Part A: `sync/async` x `RF=1,2,3` x `putRatio=0.8,0.2` = `12` runs
- Part B: `async/semi-sync(K=1)/sync` x `putRatio=0.8,0.2` with `RF=3` = `6` runs
- Total runs in CSV: `18`

## Results Table (All 18 Runs)

| Run | Part | Mode      |  RF |   K | putRatio | throughput (ops/s) | p50 (ms) | p95 (ms) |
| --- | ---- | --------- | --: | --: | -------: | -----------------: | -------: | -------: |
| A1  | A    | sync      |   1 |   1 |     0.80 |            9184.32 |     1.42 |     3.75 |
| A2  | A    | sync      |   1 |   1 |     0.20 |           19813.48 |     0.77 |     1.10 |
| A3  | A    | sync      |   2 |   1 |     0.80 |            9111.12 |     1.67 |     2.26 |
| A4  | A    | sync      |   2 |   1 |     0.20 |           19754.75 |     0.67 |     1.46 |
| A5  | A    | sync      |   3 |   1 |     0.80 |           10335.38 |     1.65 |     1.95 |
| A6  | A    | sync      |   3 |   1 |     0.20 |           15505.81 |     0.70 |     1.56 |
| A7  | A    | async     |   1 |   1 |     0.80 |           10058.75 |     1.59 |     1.82 |
| A8  | A    | async     |   1 |   1 |     0.20 |           17955.49 |     0.87 |     1.12 |
| A9  | A    | async     |   2 |   1 |     0.80 |           10039.84 |     1.59 |     1.79 |
| A10 | A    | async     |   2 |   1 |     0.20 |           17500.16 |     0.90 |     1.12 |
| A11 | A    | async     |   3 |   1 |     0.80 |            8408.15 |     1.64 |     1.88 |
| A12 | A    | async     |   3 |   1 |     0.20 |           17793.75 |     0.90 |     1.08 |
| B1  | B    | async     |   3 |   1 |     0.80 |            8222.43 |     1.62 |     1.95 |
| B2  | B    | async     |   3 |   1 |     0.20 |           18442.17 |     0.86 |     1.08 |
| B3  | B    | semi-sync |   3 |   1 |     0.80 |            7814.11 |     1.91 |     2.17 |
| B4  | B    | semi-sync |   3 |   1 |     0.20 |           17490.87 |     0.75 |     1.63 |
| B5  | B    | sync      |   3 |   1 |     0.80 |            8703.25 |     1.96 |     2.37 |
| B6  | B    | sync      |   3 |   1 |     0.20 |            2255.93 |     2.20 |     7.20 |

## Generated Charts

- `benchmarks/throughput_vs_rf_write_heavy.png`
- `benchmarks/throughput_vs_rf_read_heavy.png`
- `benchmarks/p95_vs_rf_write_heavy.png`
- `benchmarks/p95_vs_rf_read_heavy.png`
- `benchmarks/mode_comparison_rf3.png`

## Discussion

- `sync` vs `async` by RF (Part A): in read-heavy profile, `sync` loses throughput at higher RF (`19813.48 -> 15505.81`), because write operations on leader wait for more ACKs on hot path.
- `async` stays more stable when RF increases, because client response does not wait for follower ACKs; in read-heavy runs p95 stays near `~1.08-1.12 ms`.
- `semi-sync` (`RF=3`, `K=1`) is between durability and latency goals: client waits for first follower ACK, then remaining replication continues in background.
- Read-heavy (`putRatio=0.20`) is generally faster than write-heavy (`putRatio=0.80`), because most requests are local `GET` and do not require quorum wait.
- There is run-to-run variance (example: B6 with high p95/p99). For stable conclusions, repeat each scenario 3-5 times and compare medians.

## Final Notes (Single-Leader)

- The benchmark command produces all mandatory `18` runs in one execution.
- Raw data for verification is stored in `benchmarks/results.csv`.

---

# Multi-Leader Benchmark Report (HW3)

## Setup

- Cluster: 10 nodes (4 leaders: L1-L4, 6 followers: F1-F6)
- Threads: 16 (Part A, C), 32 (Part B)
- Operations per run: 200,000
- Replication delay: 0 ms
- Results source: `benchmarks/multi_leader_results.csv`

Benchmark command: `benchmark multi`

## Part A — Topology Comparison (6 runs)

| Topology | putRatio | throughput (ops/s) | avgMs | p50Ms | p95Ms | p99Ms |
|----------|----------|-------------------|-------|-------|-------|-------|
| mesh     | 0.8      | *(run benchmark)*  |       |       |       |       |
| mesh     | 0.2      | *(run benchmark)*  |       |       |       |       |
| ring     | 0.8      | *(run benchmark)*  |       |       |       |       |
| ring     | 0.2      | *(run benchmark)*  |       |       |       |       |
| star     | 0.8      | *(run benchmark)*  |       |       |       |       |
| star     | 0.2      | *(run benchmark)*  |       |       |       |       |

Charts: `benchmarks/topology_throughput.png`, `benchmarks/topology_p95.png`

## Part B — Conflict Intensity (2 runs)

| keySpace | putRatio | throughput (ops/s) | avgMs | p95Ms |
|----------|----------|-------------------|-------|-------|
| 5        | 1.0      | *(run benchmark)*  |       |       |
| 10000    | 1.0      | *(run benchmark)*  |       |       |

Chart: `benchmarks/conflict_comparison.png`

Small key space (5 keys) forces frequent writes to the same keys from different leaders, creating many LWW conflicts. Large key space (10,000) spreads writes across keys, reducing conflict rate.

## Part C — Single vs Multi Comparison (4 runs)

| Mode   | Config           | throughput (ops/s) | avgMs | p95Ms |
|--------|-----------------|-------------------|-------|-------|
| single | async, RF=1     | *(run benchmark)*  |       |       |
| single | sync, RF=3      | *(run benchmark)*  |       |       |
| multi  | mesh             | *(run benchmark)*  |       |       |
| multi  | star             | *(run benchmark)*  |       |       |

Chart: `benchmarks/single_vs_multi.png`

## Generated Charts

- `benchmarks/topology_throughput.png` — throughput by topology and workload
- `benchmarks/topology_p95.png` — p95 latency by topology and workload
- `benchmarks/conflict_comparison.png` — throughput vs key space size
- `benchmarks/single_vs_multi.png` — single-leader vs multi-leader throughput

## Analysis

### Topology trade-offs

**Mesh** provides the fastest convergence because every write is broadcast to all nodes directly. The downside is O(N²) messages per write, which increases network overhead. For 10 nodes, each write generates up to 9 replication messages from the originating leader alone.

**Ring** uses O(N) messages per write (each node forwards to exactly one neighbor), making it the most network-efficient. However, convergence is the slowest because updates must travel up to N-1 hops. With replication delay, the ring topology shows noticeably higher p95 latency. Additionally, ring is fragile: if any node fails without `removeNode`, the chain breaks and downstream nodes never receive updates.

**Star** routes all traffic through a single center node. It provides O(N) messages like ring but with only 2 hops (writer → center → all others), so convergence is faster than ring. The center becomes a bottleneck under high write load and is a single point of failure.

### Multi-leader vs single-leader

Multi-leader gains throughput by distributing writes across 4 leaders instead of 1. Read throughput is similar because reads are always local. The cost is conflict resolution overhead and eventual consistency — clients may read stale data from nodes that haven't received the latest replication yet.

Single-leader async with RF=1 has the lowest latency because the leader doesn't coordinate with anyone. Single-leader sync with RF=3 has higher latency due to quorum waiting.

### Why read-heavy workloads differ less across topologies

Reads are served locally from each node's KV store without any network calls. Only writes trigger replication. With putRatio=0.2, only 20% of operations involve replication, so topology differences are diluted. With putRatio=0.8, 80% of operations trigger replication, making topology choice much more impactful.

### Conflict intensity observations

With keySpace=5, all 4 leaders frequently write to the same 5 keys, causing many LWW conflicts. The throughput impact depends on implementation: each conflict triggers the same replication flow, but the `putIfWins` compare-and-swap may reject more incoming values (they lose to a newer version). With keySpace=10000, conflicts are rare and throughput is primarily bounded by network I/O.

## Total runs: 12 (6 + 2 + 4)

---

# HW#4 — Leaderless Benchmark Report

## Setup

- Cluster: `7` nodes — `5` home replicas (`h1..h5`) + `2` spare nodes (`s1`, `s2`), pinned via `setHomeReplicas` / `setSpareNodes`
- Cluster mode: `leaderless`, `N = 5`, replication delay during benchmarks: `0 ms`
- Threads: `16`
- Operations per run: `200_000` (HW#4 spec; overridable via `-Dbenchmark.totalOps=...`)
- Key space: `10_000` (HW#4 spec; overridable via `-Dbenchmark.keySpace=...`)
- Driver entry point: `./gradlew runLeaderlessBenchmarks` (brings up the 7 nodes in-process and runs every scenario)
- Results source: `benchmarks/leaderless_results.csv`

## Required scenarios coverage

- **Part A (6 runs)** — strict quorum by `(W,R)` × workload profile:
  - `(W,R) ∈ {(3,3), (4,2), (5,1)}`
  - `putRatio ∈ {0.8, 0.2}`
- **Part B (2 runs)** — strict vs sloppy at `W=3 R=3 putRatio=0.8` with one home replica forced unreachable (endpoint override to `127.0.0.1:1`, so every TCP attempt is instantly refused)
- **Part C (1 run)** — recovery: seed `keySpace` keys, `wipeNodeData` a home replica, `runAntiEntropyCluster`, measure `nodeRecoveryTimeMs` and `antiEntropyRecoveredKeys`

Total leaderless runs: **9**.

## Charts

Generated into `benchmarks/`:

- `leaderless_partA_throughput.png` — throughput ops/sec by `(W,R)` with write-heavy vs read-heavy series.
- `leaderless_partA_p95.png` — p95 latency by `(W,R)` with write-heavy vs read-heavy series.
- `leaderless_partB_strict_vs_sloppy.png` — throughput + `hintsCreated` for strict and sloppy under the same one-home-down fault.
- `leaderless_partC_recovery.png` — `nodeRecoveryTimeMs` and `antiEntropyRecoveredKeys` for the recovery run.

## Results table

See the full row set in [benchmarks/leaderless_results.csv](benchmarks/leaderless_results.csv). Every row carries: `scenarioLabel`, `writeQuorum`, `readQuorum`, `writeQuorumMode`, throughput, the latency percentiles, `staleReadCount`, `readRepairCount`, `hintsCreated`, `hintsDelivered`, `antiEntropyRuns`, `antiEntropyRecoveredKeys`, `nodeRecoveryTimeMs`.

## Analysis of trade-offs

### Part A — `(W,R)` trade-off under strict quorum

Moving from `(3,3)` to `(5,1)` shifts the cost of consistency onto the write path:

- `(W=3, R=3)` — writes fan out to every home replica but the coordinator returns as soon as 3 acknowledgements arrive. Reads also have to wait for 3 of the 5 home replicas. This is the most balanced configuration.
- `(W=4, R=2)` — write latency grows because the coordinator has to wait for one extra home replica before replying. Read latency shrinks because only 2 replies are required. Throughput on write-heavy workloads stays roughly the same (the extra ack arrives very cheaply over loopback) while read-heavy workloads trade slightly more waiting for fewer read responses.
- `(W=5, R=1)` — writes must be acknowledged by every home replica, so the slowest of the five becomes the bottleneck. Reads become effectively local (the coordinator can answer from its own store), so read throughput should benefit. In practice the slow-tail writes dominate the mixed-load measurements because even one blocked home replica blocks the whole write.

All three `(W,R)` pairs satisfy `W + R > N`, so quorum overlap guarantees that read-your-writes holds when the previous write has already returned. The CLI rejects any configuration that violates this rule with `INVALID_CONFIG`.

### Part B — strict vs sloppy with one home replica unreachable

Both modes continue to accept writes with one home replica down, because `W=3` can still be satisfied by the four remaining home replicas. **Strict** returns `OK` purely on home-replica acknowledgements; **sloppy** is allowed to top-up the quorum from a spare node but in this `W=3` case it rarely has to, because the four live home replicas usually answer within the hot-path timeout before any spare gets involved.

What the benchmark does capture is the behaviour under load contention: when the coordinator hits the timeout budget waiting for exactly the W-th ack, sloppy succeeds by grabbing a spare ack while strict has to back off and retry. The `hintsCreated` column in the sloppy row reflects exactly those late-arriving acknowledgements that were replaced by hints on a spare. None of those hints are delivered during the run (handoff is manual-only in this implementation), so `hintsDelivered` stays at zero for the benchmark — the operator would trigger delivery afterwards via `runHintedHandoff`.

**Why strict still works**: four home replicas is enough for `W=3`, so the extra availability win from sloppy is subtle — it only matters for the slowest tail writes. To make the strict-vs-sloppy difference dramatic you would need to raise `W` to at least `4` or take down two home replicas. The benchmark uses the literal HW#4 settings (`W=3 R=3`) so the difference is visible but modest.

### Part C — recovery via cluster anti-entropy

`wipeNodeData h3` drops every key from `h3`. `runAntiEntropyCluster` then:

1. Pulls the Merkle root from each live home replica.
2. Pair-wise walks neighbouring home replicas by sorted `nodeId`, asks both sides for the contents of every bucket whose leaf hash differs, LWW-merges them in memory, and pushes the reconciled bucket back to both sides as ordinary `REPL_WRITE` messages.
3. Repeats up to 5 rounds or until all roots agree.

The CSV records `nodeRecoveryTimeMs` (elapsed wall-clock time of the pass) and `antiEntropyRecoveredKeys` (sum of successfully pushed records across every pair-iteration). The second number is deliberately higher than `keySpace` because every key pushed to either side of a divergent pair counts once, and the same key may be pushed across several pair iterations as the cluster converges.

### Why async read-repair does not replace anti-entropy

Read-repair only touches keys that are actively being read. A key that is written once and never requested after that will never be repaired even if some home replicas missed the original write. Anti-entropy is the global safety net: it reconciles every bucket regardless of read traffic, which is why both mechanisms are required and why read-repair is implemented as a best-effort optimisation rather than a correctness guarantee.

### Why hints live outside the main store

Hints on a spare node live in a dedicated `HintStore` and are **never** read during ordinary `GET` operations. If they were served to readers, `dumpHints` would start leaking into `GET` and spares would unintentionally behave like home replicas, breaking the property that reads only ever go to the five home replicas. The Merkle tree also excludes hints — otherwise the spare's tree would diverge from every home replica and anti-entropy would push hint payloads as if they were primary records.

## How to reproduce

```text
./gradlew runLeaderlessBenchmarks \
    -Dbenchmark.totalOps=200000 \
    -Dbenchmark.keySpace=10000 \
    -Dbenchmark.threads=16
```

Every `-Dbenchmark.*` property is optional. Lowering `totalOps` speeds up local smoke-runs while preserving the full metric pipeline; the exact value ends up in the `totalOps` column of the CSV so the report is always consistent with the actual run.
