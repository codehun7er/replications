package com.codehun7er.node.leaderless;

import com.codehun7er.common.protocol.WriteQuorumMode;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public final class LeaderlessConfig {
    public static final int FIXED_HOME_REPLICA_COUNT = 5;
    public static final int FIXED_SPARE_NODE_COUNT = 2;

    private final List<String> homeReplicaNodeIds;
    private final List<String> spareNodeIds;
    private final int writeQuorum;
    private final int readQuorum;
    private final WriteQuorumMode writeQuorumMode;

    public LeaderlessConfig(List<String> homeReplicaNodeIds,
                            List<String> spareNodeIds,
                            int writeQuorum,
                            int readQuorum,
                            WriteQuorumMode writeQuorumMode) {
        this.homeReplicaNodeIds = homeReplicaNodeIds == null ? Collections.emptyList() : List.copyOf(homeReplicaNodeIds);
        this.spareNodeIds = spareNodeIds == null ? Collections.emptyList() : List.copyOf(spareNodeIds);
        this.writeQuorum = writeQuorum;
        this.readQuorum = readQuorum;
        this.writeQuorumMode = writeQuorumMode == null ? WriteQuorumMode.STRICT : writeQuorumMode;
    }

    public static LeaderlessConfig empty() {
        return new LeaderlessConfig(Collections.emptyList(), Collections.emptyList(), 0, 0, WriteQuorumMode.STRICT);
    }

    public void validateForLeaderlessMode() {
        if (homeReplicaNodeIds.size() != FIXED_HOME_REPLICA_COUNT) {
            throw new IllegalArgumentException("Leaderless mode requires exactly " + FIXED_HOME_REPLICA_COUNT + " home replicas, got " + homeReplicaNodeIds.size());
        }
        if (spareNodeIds.size() != FIXED_SPARE_NODE_COUNT) {
            throw new IllegalArgumentException("Leaderless mode requires exactly " + FIXED_SPARE_NODE_COUNT + " spare nodes, got " + spareNodeIds.size());
        }
        Set<String> deduplicatedHomeIds = new LinkedHashSet<>(homeReplicaNodeIds);
        if (deduplicatedHomeIds.size() != homeReplicaNodeIds.size()) {
            throw new IllegalArgumentException("Home replica list contains duplicate node ids");
        }
        for (String spareNodeId : spareNodeIds) {
            if (deduplicatedHomeIds.contains(spareNodeId)) {
                throw new IllegalArgumentException("Spare node " + spareNodeId + " cannot simultaneously be a home replica");
            }
        }
        if (writeQuorum < 1 || writeQuorum > FIXED_HOME_REPLICA_COUNT) {
            throw new IllegalArgumentException("Write quorum W must be in 1.." + FIXED_HOME_REPLICA_COUNT);
        }
        if (readQuorum < 1 || readQuorum > FIXED_HOME_REPLICA_COUNT) {
            throw new IllegalArgumentException("Read quorum R must be in 1.." + FIXED_HOME_REPLICA_COUNT);
        }
        if (writeQuorum + readQuorum <= FIXED_HOME_REPLICA_COUNT) {
            throw new IllegalArgumentException("Leaderless mode requires W + R > " + FIXED_HOME_REPLICA_COUNT + " (got W=" + writeQuorum + ", R=" + readQuorum + ")");
        }
    }

    public List<String> getHomeReplicaNodeIds() {
        return homeReplicaNodeIds;
    }

    public List<String> getSpareNodeIds() {
        return spareNodeIds;
    }

    public int getWriteQuorum() {
        return writeQuorum;
    }

    public int getReadQuorum() {
        return readQuorum;
    }

    public WriteQuorumMode getWriteQuorumMode() {
        return writeQuorumMode;
    }

    public boolean isHomeReplica(String nodeId) {
        return homeReplicaNodeIds.contains(nodeId);
    }

    public boolean isSpareNode(String nodeId) {
        return spareNodeIds.contains(nodeId);
    }
}
