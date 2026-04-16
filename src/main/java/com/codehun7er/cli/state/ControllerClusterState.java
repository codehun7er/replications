package com.codehun7er.cli.state;

import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.ClusterUpdatePayload;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.node.leaderless.LeaderlessConfig;
import com.codehun7er.node.replication.ReplicationConfig;
import com.codehun7er.node.replication.ReplicationMode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ControllerClusterState {
    private final LinkedHashMap<String, NodeEndpoint> nodesById;
    private String leaderNodeId;
    private ReplicationConfig replicationConfig;
    private ClusterMode clusterMode;
    private TopologyType topologyType;
    private String starCenterNodeId;
    private Set<String> leaderNodeIds;
    private Map<String, List<String>> followerAssignmentsByLeaderId;
    private List<String> homeReplicaNodeIds;
    private List<String> spareNodeIds;
    private int writeQuorum;
    private int readQuorum;
    private WriteQuorumMode writeQuorumMode;

    public ControllerClusterState() {
        this.nodesById = new LinkedHashMap<>();
        this.replicationConfig = ReplicationConfig.defaultConfig();
        this.clusterMode = ClusterMode.SINGLE;
        this.topologyType = TopologyType.MESH;
        this.leaderNodeIds = new LinkedHashSet<>();
        this.followerAssignmentsByLeaderId = new LinkedHashMap<>();
        this.homeReplicaNodeIds = new ArrayList<>();
        this.spareNodeIds = new ArrayList<>();
        this.writeQuorum = 0;
        this.readQuorum = 0;
        this.writeQuorumMode = WriteQuorumMode.STRICT;
    }

    public synchronized void addNode(String nodeId, String host, int port) {
        if (nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("nodeId cannot be empty");
        }
        if (nodesById.containsKey(nodeId)) {
            throw new IllegalArgumentException("Node already exists: " + nodeId);
        }
        nodesById.put(nodeId, new NodeEndpoint(nodeId, host, port));
        if (leaderNodeId == null) {
            leaderNodeId = nodeId;
        }
        validateReplicationConfig();
    }

    public synchronized void removeNode(String nodeId) {
        if (nodesById.remove(nodeId) == null) {
            throw new IllegalArgumentException("Unknown node: " + nodeId);
        }
        if (nodeId.equals(leaderNodeId)) {
            leaderNodeId = nodesById.isEmpty() ? null : nodesById.keySet().iterator().next();
        }
        validateReplicationConfig();
    }

    public synchronized void setLeader(String nodeId) {
        if (!nodesById.containsKey(nodeId)) {
            throw new IllegalArgumentException("Unknown node: " + nodeId);
        }
        leaderNodeId = nodeId;
    }

    public synchronized void setReplicationMode(ReplicationMode replicationMode) {
        replicationConfig = replicationConfig.withMode(replicationMode);
        validateReplicationConfig();
    }

    public synchronized void setReplicationFactor(int replicationFactor) {
        replicationConfig = replicationConfig.withReplicationFactor(replicationFactor);
        validateReplicationConfig();
    }

    public synchronized void setSemiSyncAcknowledgements(int semiSyncAcknowledgements) {
        replicationConfig = replicationConfig.withSemiSyncAcknowledgements(semiSyncAcknowledgements);
        validateReplicationConfig();
    }

    public synchronized void setReplicationDelay(int minimumDelayMilliseconds, int maximumDelayMilliseconds) {
        replicationConfig = replicationConfig.withReplicationDelay(minimumDelayMilliseconds, maximumDelayMilliseconds);
        validateReplicationConfig();
    }

    public synchronized void validateReplicationConfig() {
        replicationConfig.validateForClusterSize(Math.max(1, nodesById.size()));
    }

    public synchronized void setHomeReplicas(List<String> homeReplicaNodeIds) {
        for (String homeReplicaNodeId : homeReplicaNodeIds) {
            if (!nodesById.containsKey(homeReplicaNodeId)) {
                throw new IllegalArgumentException("Unknown node: " + homeReplicaNodeId);
            }
        }
        this.homeReplicaNodeIds = new ArrayList<>(homeReplicaNodeIds);
    }

    public synchronized void setSpareNodes(List<String> spareNodeIds) {
        for (String spareNodeId : spareNodeIds) {
            if (!nodesById.containsKey(spareNodeId)) {
                throw new IllegalArgumentException("Unknown node: " + spareNodeId);
            }
        }
        this.spareNodeIds = new ArrayList<>(spareNodeIds);
    }

    public synchronized void setQuorum(int writeQuorum, int readQuorum) {
        LeaderlessConfig candidateConfig = new LeaderlessConfig(
                homeReplicaNodeIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);

        if (clusterMode == ClusterMode.LEADERLESS) {
            candidateConfig.validateForLeaderlessMode();
        }
        this.writeQuorum = writeQuorum;
        this.readQuorum = readQuorum;
    }

    public synchronized void setWriteQuorumMode(WriteQuorumMode writeQuorumMode) {
        this.writeQuorumMode = writeQuorumMode;
    }

    public synchronized void setClusterMode(ClusterMode clusterMode) {
        this.clusterMode = clusterMode;
    }

    public synchronized void setTopologyType(TopologyType topologyType) {
        this.topologyType = topologyType;
    }

    public synchronized void setStarCenterNodeId(String starCenterNodeId) {
        if (starCenterNodeId != null && !nodesById.containsKey(starCenterNodeId)) {
            throw new IllegalArgumentException("Unknown node: " + starCenterNodeId);
        }
        this.starCenterNodeId = starCenterNodeId;
    }

    public synchronized void setLeaders(List<String> leaderIds) {
        for (String leaderId : leaderIds) {
            if (!nodesById.containsKey(leaderId)) {
                throw new IllegalArgumentException("Unknown node: " + leaderId);
            }
        }
        this.leaderNodeIds = new LinkedHashSet<>(leaderIds);
        autoAssignFollowers();
    }

    private void autoAssignFollowers() {
        followerAssignmentsByLeaderId = new LinkedHashMap<>();
        List<String> leaders = new ArrayList<>(leaderNodeIds);
        for (String leaderId : leaders) {
            followerAssignmentsByLeaderId.put(leaderId, new ArrayList<>());
        }

        if (leaders.isEmpty()) {
            return;
        }

        int leaderIndex = 0;
        for (String nodeId : nodesById.keySet()) {
            if (!leaderNodeIds.contains(nodeId)) {
                followerAssignmentsByLeaderId.get(leaders.get(leaderIndex % leaders.size())).add(nodeId);
                leaderIndex++;
            }
        }
    }

    public synchronized ClusterMode getClusterMode() {
        return clusterMode;
    }

    public synchronized TopologyType getTopologyType() {
        return topologyType;
    }

    public synchronized Set<String> getLeaderNodeIds() {
        return new LinkedHashSet<>(leaderNodeIds);
    }

    public synchronized ClusterUpdatePayload toClusterUpdatePayload() {
        ClusterUpdatePayload clusterUpdatePayload = new ClusterUpdatePayload();
        clusterUpdatePayload.setNodesById(new LinkedHashMap<>(nodesById));
        clusterUpdatePayload.setLeaderNodeId(leaderNodeId);
        clusterUpdatePayload.setReplicationMode(replicationConfig.getReplicationMode());
        clusterUpdatePayload.setReplicationFactor(replicationConfig.getReplicationFactor());
        clusterUpdatePayload.setSemiSyncAcknowledgements(replicationConfig.getSemiSyncAcknowledgements());
        clusterUpdatePayload.setReplicationDelayMinimumMilliseconds(replicationConfig.getReplicationDelayMinimumMilliseconds());
        clusterUpdatePayload.setReplicationDelayMaximumMilliseconds(replicationConfig.getReplicationDelayMaximumMilliseconds());
        clusterUpdatePayload.setHotPathTimeoutMilliseconds(replicationConfig.getHotPathTimeoutMilliseconds());
        clusterUpdatePayload.setClusterMode(clusterMode);
        clusterUpdatePayload.setTopologyType(topologyType);
        clusterUpdatePayload.setStarCenterNodeId(starCenterNodeId);
        clusterUpdatePayload.setLeaderNodeIds(new ArrayList<>(leaderNodeIds));
        clusterUpdatePayload.setFollowerAssignmentsByLeaderId(new LinkedHashMap<>(followerAssignmentsByLeaderId));
        clusterUpdatePayload.setHomeReplicaNodeIds(new ArrayList<>(homeReplicaNodeIds));
        clusterUpdatePayload.setSpareNodeIds(new ArrayList<>(spareNodeIds));
        clusterUpdatePayload.setWriteQuorum(writeQuorum);
        clusterUpdatePayload.setReadQuorum(readQuorum);
        clusterUpdatePayload.setWriteQuorumMode(writeQuorumMode);
        return clusterUpdatePayload;
    }

    public synchronized Map<String, NodeEndpoint> getNodesByIdSnapshot() {
        return new LinkedHashMap<>(nodesById);
    }

    public synchronized String getLeaderNodeId() {
        return leaderNodeId;
    }

    public synchronized ReplicationConfig getReplicationConfigSnapshot() {
        return replicationConfig;
    }

    public synchronized NodeEndpoint getNodeEndpoint(String nodeId) {
        return nodesById.get(nodeId);
    }

    public synchronized List<String> getHomeReplicaNodeIds() {
        return new ArrayList<>(homeReplicaNodeIds);
    }

    public synchronized List<String> getSpareNodeIds() {
        return new ArrayList<>(spareNodeIds);
    }

    public synchronized int getWriteQuorum() {
        return writeQuorum;
    }

    public synchronized int getReadQuorum() {
        return readQuorum;
    }

    public synchronized WriteQuorumMode getWriteQuorumMode() {
        return writeQuorumMode;
    }

    public synchronized void overrideNodeEndpoint(String nodeId, String host, int port) {
        if (!nodesById.containsKey(nodeId)) {
            throw new IllegalArgumentException("Unknown node: " + nodeId);
        }
        nodesById.put(nodeId, new NodeEndpoint(nodeId, host, port));
    }
}
