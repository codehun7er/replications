package com.codehun7er.node.state;

import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.ClusterUpdatePayload;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.node.leaderless.LeaderlessConfig;
import com.codehun7er.node.replication.ReplicationConfig;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

public class NodeRuntimeState {
    private final String localNodeId;
    private Map<String, NodeEndpoint> nodesById;
    private String leaderNodeId;
    private ReplicationConfig replicationConfig;
    private ClusterMode clusterMode;
    private TopologyType topologyType;
    private String starCenterNodeId;
    private Set<String> leaderNodeIds;
    private Map<String, List<String>> followerAssignmentsByLeaderId;
    private LeaderlessConfig leaderlessConfig;

    private final AtomicLong staleReadCount = new AtomicLong(0);
    private final AtomicLong readRepairCount = new AtomicLong(0);
    private final AtomicLong hintsCreatedCount = new AtomicLong(0);
    private final AtomicLong hintsDeliveredCount = new AtomicLong(0);
    private final AtomicLong antiEntropyRunCount = new AtomicLong(0);
    private final AtomicLong antiEntropyRecoveredKeyCount = new AtomicLong(0);

    public NodeRuntimeState(String localNodeId, NodeEndpoint localEndpoint) {
        this.localNodeId = localNodeId;
        this.nodesById = new LinkedHashMap<>();
        this.nodesById.put(localNodeId, localEndpoint);
        this.leaderNodeId = localNodeId;
        this.replicationConfig = ReplicationConfig.defaultConfig();
        this.clusterMode = ClusterMode.SINGLE;
        this.topologyType = TopologyType.MESH;
        this.starCenterNodeId = null;
        this.leaderNodeIds = new LinkedHashSet<>();
        this.followerAssignmentsByLeaderId = new LinkedHashMap<>();
        this.leaderlessConfig = LeaderlessConfig.empty();
    }

    public synchronized void applyClusterUpdate(ClusterUpdatePayload clusterUpdatePayload) {
        Map<String, NodeEndpoint> updatedNodesById = new LinkedHashMap<>(clusterUpdatePayload.getNodesById());

        if (!updatedNodesById.containsKey(localNodeId)) {
            NodeEndpoint localEndpoint = nodesById.get(localNodeId);

            if (localEndpoint != null) {
                updatedNodesById.put(localNodeId, localEndpoint);
            }
        }

        ReplicationConfig updatedReplicationConfig = new ReplicationConfig(
                clusterUpdatePayload.getReplicationMode(),
                clusterUpdatePayload.getReplicationFactor(),
                clusterUpdatePayload.getSemiSyncAcknowledgements(),
                clusterUpdatePayload.getHotPathTimeoutMilliseconds(),
                clusterUpdatePayload.getReplicationDelayMinimumMilliseconds(),
                clusterUpdatePayload.getReplicationDelayMaximumMilliseconds()
        );

        ClusterMode updatedClusterMode = clusterUpdatePayload.getClusterMode() != null
                ? clusterUpdatePayload.getClusterMode()
                : ClusterMode.SINGLE;

        LeaderlessConfig updatedLeaderlessConfig = new LeaderlessConfig(
                clusterUpdatePayload.getHomeReplicaNodeIds(),
                clusterUpdatePayload.getSpareNodeIds(),
                clusterUpdatePayload.getWriteQuorum(),
                clusterUpdatePayload.getReadQuorum(),
                clusterUpdatePayload.getWriteQuorumMode() == null ? WriteQuorumMode.STRICT : clusterUpdatePayload.getWriteQuorumMode()
        );

        if (updatedClusterMode == ClusterMode.LEADERLESS) {
            updatedLeaderlessConfig.validateForLeaderlessMode();
        } else {
            updatedReplicationConfig.validateForClusterSize(updatedNodesById.size());
        }

        this.nodesById = updatedNodesById;
        this.leaderNodeId = clusterUpdatePayload.getLeaderNodeId();
        this.replicationConfig = updatedReplicationConfig;
        this.clusterMode = updatedClusterMode;
        this.topologyType = clusterUpdatePayload.getTopologyType() != null
                ? clusterUpdatePayload.getTopologyType()
                : TopologyType.MESH;
        this.starCenterNodeId = clusterUpdatePayload.getStarCenterNodeId();
        this.leaderNodeIds = clusterUpdatePayload.getLeaderNodeIds() != null
                ? new LinkedHashSet<>(clusterUpdatePayload.getLeaderNodeIds())
                : new LinkedHashSet<>();
        this.followerAssignmentsByLeaderId = clusterUpdatePayload.getFollowerAssignmentsByLeaderId() != null
                ? new LinkedHashMap<>(clusterUpdatePayload.getFollowerAssignmentsByLeaderId())
                : new LinkedHashMap<>();
        this.leaderlessConfig = updatedLeaderlessConfig;
    }

    public synchronized String getLocalNodeId() {
        return localNodeId;
    }

    public synchronized boolean isLeader() {
        return localNodeId.equals(leaderNodeId);
    }

    public synchronized boolean isMultiMode() {
        return clusterMode == ClusterMode.MULTI;
    }

    public synchronized boolean isLeaderlessMode() {
        return clusterMode == ClusterMode.LEADERLESS;
    }

    public synchronized boolean isMultiLeader() {
        return clusterMode == ClusterMode.MULTI && leaderNodeIds.contains(localNodeId);
    }

    public synchronized boolean isMultiFollower() {
        return clusterMode == ClusterMode.MULTI && !leaderNodeIds.contains(localNodeId);
    }

    public synchronized String getLeaderNodeId() {
        return leaderNodeId;
    }

    public synchronized Set<String> getLeaderNodeIds() {
        return new LinkedHashSet<>(leaderNodeIds);
    }

    public synchronized NodeEndpoint getLeaderEndpoint() {
        return nodesById.get(leaderNodeId);
    }

    public synchronized Map<String, NodeEndpoint> getNodesByIdSnapshot() {
        return new LinkedHashMap<>(nodesById);
    }

    public synchronized List<NodeEndpoint> getFollowerEndpointsSnapshot() {
        List<NodeEndpoint> followerEndpoints = new ArrayList<>();
        for (NodeEndpoint nodeEndpoint : nodesById.values()) {
            if (!nodeEndpoint.getNodeId().equals(localNodeId)) {
                followerEndpoints.add(nodeEndpoint);
            }
        }

        return followerEndpoints;
    }

    public synchronized List<String> getAssignedFollowerIds() {
        List<String> followerIds = followerAssignmentsByLeaderId.get(localNodeId);
        return followerIds != null ? new ArrayList<>(followerIds) : Collections.emptyList();
    }

    public synchronized List<String> getSortedNodeIds() {
        List<String> sortedNodeIds = new ArrayList<>(nodesById.keySet());
        Collections.sort(sortedNodeIds);
        return sortedNodeIds;
    }

    public synchronized NodeEndpoint getNodeEndpoint(String nodeId) {
        return nodesById.get(nodeId);
    }

    public synchronized int getClusterSize() {
        return nodesById.size();
    }

    public synchronized ReplicationConfig getReplicationConfigSnapshot() {
        return replicationConfig;
    }

    public synchronized ClusterMode getClusterMode() {
        return clusterMode;
    }

    public synchronized TopologyType getTopologyType() {
        return topologyType;
    }

    public synchronized String getStarCenterNodeId() {
        return starCenterNodeId;
    }

    public synchronized Map<String, List<String>> getFollowerAssignmentsByLeaderId() {
        return new LinkedHashMap<>(followerAssignmentsByLeaderId);
    }

    public synchronized LeaderlessConfig getLeaderlessConfigSnapshot() {
        return leaderlessConfig;
    }

    public void incrementStaleReadCount(long delta) {
        staleReadCount.addAndGet(delta);
    }

    public void incrementReadRepairCount(long delta) {
        readRepairCount.addAndGet(delta);
    }

    public void incrementHintsCreatedCount(long delta) {
        hintsCreatedCount.addAndGet(delta);
    }

    public void incrementHintsDeliveredCount(long delta) {
        hintsDeliveredCount.addAndGet(delta);
    }

    public void incrementAntiEntropyRunCount(long delta) {
        antiEntropyRunCount.addAndGet(delta);
    }

    public void incrementAntiEntropyRecoveredKeyCount(long delta) {
        antiEntropyRecoveredKeyCount.addAndGet(delta);
    }

    public long getStaleReadCount() {
        return staleReadCount.get();
    }

    public long getReadRepairCount() {
        return readRepairCount.get();
    }

    public long getHintsCreatedCount() {
        return hintsCreatedCount.get();
    }

    public long getHintsDeliveredCount() {
        return hintsDeliveredCount.get();
    }

    public long getAntiEntropyRunCount() {
        return antiEntropyRunCount.get();
    }

    public long getAntiEntropyRecoveredKeyCount() {
        return antiEntropyRecoveredKeyCount.get();
    }

    public void resetLeaderlessMetrics() {
        staleReadCount.set(0);
        readRepairCount.set(0);
        hintsCreatedCount.set(0);
        hintsDeliveredCount.set(0);
        antiEntropyRunCount.set(0);
        antiEntropyRecoveredKeyCount.set(0);
    }
}
