package com.codehun7er.benchmark;

import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.node.replication.ReplicationMode;

public record BenchmarkResult(
        ReplicationMode replicationMode,
        int replicationFactor,
        int semiSyncAcknowledgements,
        int threads,
        double putRatio,
        int totalOperations,
        double throughputOperationsPerSecond,
        double averageMilliseconds,
        double p50Milliseconds,
        double p75Milliseconds,
        double p95Milliseconds,
        double p99Milliseconds,
        ClusterMode clusterMode,
        TopologyType topologyType,
        int keySpace,
        long conflictCount,
        long overwriteCount,
        int writeQuorum,
        int readQuorum,
        WriteQuorumMode writeQuorumMode,
        String scenarioLabel,
        long staleReadCount,
        long readRepairCount,
        long hintsCreatedCount,
        long hintsDeliveredCount,
        long antiEntropyRunCount,
        long antiEntropyRecoveredKeyCount,
        long nodeRecoveryTimeMilliseconds
) {
    public BenchmarkResult(ReplicationMode replicationMode, int replicationFactor, int semiSyncAcknowledgements,
                            int threads, double putRatio, int totalOperations,
                            double throughputOperationsPerSecond, double averageMilliseconds,
                            double p50Milliseconds, double p75Milliseconds,
                            double p95Milliseconds, double p99Milliseconds) {
        this(replicationMode, replicationFactor, semiSyncAcknowledgements, threads, putRatio, totalOperations,
                throughputOperationsPerSecond, averageMilliseconds, p50Milliseconds, p75Milliseconds,
                p95Milliseconds, p99Milliseconds, ClusterMode.SINGLE, null, 1000, 0, 0,
                0, 0, null, null,
                0, 0, 0, 0, 0, 0, 0);
    }

    public BenchmarkResult(ReplicationMode replicationMode, int replicationFactor, int semiSyncAcknowledgements,
                            int threads, double putRatio, int totalOperations,
                            double throughputOperationsPerSecond, double averageMilliseconds,
                            double p50Milliseconds, double p75Milliseconds,
                            double p95Milliseconds, double p99Milliseconds,
                            ClusterMode clusterMode, TopologyType topologyType, int keySpace,
                            long conflictCount, long overwriteCount) {
        this(replicationMode, replicationFactor, semiSyncAcknowledgements, threads, putRatio, totalOperations,
                throughputOperationsPerSecond, averageMilliseconds, p50Milliseconds, p75Milliseconds,
                p95Milliseconds, p99Milliseconds, clusterMode, topologyType, keySpace, conflictCount, overwriteCount,
                0, 0, null, null,
                0, 0, 0, 0, 0, 0, 0);
    }

    public String toCsvLine() {
        return String.format(
                "%s,%d,%d,%d,%.2f,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%s,%s,%d,%d,%d,%d,%d,%s,%s,%d,%d,%d,%d,%d,%d,%d",
                replicationMode.name().toLowerCase(),
                replicationFactor,
                semiSyncAcknowledgements,
                threads,
                putRatio,
                totalOperations,
                throughputOperationsPerSecond,
                averageMilliseconds,
                p50Milliseconds,
                p75Milliseconds,
                p95Milliseconds,
                p99Milliseconds,
                clusterMode != null ? clusterMode.name().toLowerCase() : "single",
                topologyType != null ? topologyType.name().toLowerCase() : "",
                keySpace,
                conflictCount,
                overwriteCount,
                writeQuorum,
                readQuorum,
                writeQuorumMode != null ? writeQuorumMode.name().toLowerCase() : "",
                scenarioLabel != null ? scenarioLabel : "",
                staleReadCount,
                readRepairCount,
                hintsCreatedCount,
                hintsDeliveredCount,
                antiEntropyRunCount,
                antiEntropyRecoveredKeyCount,
                nodeRecoveryTimeMilliseconds
        );
    }
}
