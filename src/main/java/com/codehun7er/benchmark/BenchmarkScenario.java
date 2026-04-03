package com.codehun7er.benchmark;

import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.node.replication.ReplicationMode;

public record BenchmarkScenario(
        ReplicationMode replicationMode,
        int replicationFactor,
        int semiSyncAcknowledgements,
        int threads,
        double putRatio,
        int totalOperations,
        ClusterMode clusterMode,
        TopologyType topologyType,
        int keySpace
) {
    public BenchmarkScenario(ReplicationMode replicationMode, int replicationFactor, int semiSyncAcknowledgements,
                              int threads, double putRatio, int totalOperations) {
        this(replicationMode, replicationFactor, semiSyncAcknowledgements, threads, putRatio, totalOperations,
                ClusterMode.SINGLE, null, 1000);
    }
}
