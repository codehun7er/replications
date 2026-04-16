package com.codehun7er.common.protocol;

import com.codehun7er.node.replication.ReplicationMode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ClusterUpdatePayload {
    private Map<String, NodeEndpoint> nodesById = new LinkedHashMap<>();
    private String leaderNodeId;
    private ReplicationMode replicationMode;
    private int replicationFactor;
    private int semiSyncAcknowledgements;
    private int replicationDelayMinimumMilliseconds;
    private int replicationDelayMaximumMilliseconds;
    private int hotPathTimeoutMilliseconds;
    private ClusterMode clusterMode;
    private TopologyType topologyType;
    private String starCenterNodeId;
    private List<String> leaderNodeIds = new ArrayList<>();
    private Map<String, List<String>> followerAssignmentsByLeaderId = new LinkedHashMap<>();

    private List<String> homeReplicaNodeIds = new ArrayList<>();
    private List<String> spareNodeIds = new ArrayList<>();
    private int writeQuorum;
    private int readQuorum;
    private WriteQuorumMode writeQuorumMode;

    public Map<String, NodeEndpoint> getNodesById() {
        return nodesById;
    }

    public void setNodesById(Map<String, NodeEndpoint> nodesById) {
        this.nodesById = nodesById;
    }

    public String getLeaderNodeId() {
        return leaderNodeId;
    }

    public void setLeaderNodeId(String leaderNodeId) {
        this.leaderNodeId = leaderNodeId;
    }

    public ReplicationMode getReplicationMode() {
        return replicationMode;
    }

    public void setReplicationMode(ReplicationMode replicationMode) {
        this.replicationMode = replicationMode;
    }

    public int getReplicationFactor() {
        return replicationFactor;
    }

    public void setReplicationFactor(int replicationFactor) {
        this.replicationFactor = replicationFactor;
    }

    public int getSemiSyncAcknowledgements() {
        return semiSyncAcknowledgements;
    }

    public void setSemiSyncAcknowledgements(int semiSyncAcknowledgements) {
        this.semiSyncAcknowledgements = semiSyncAcknowledgements;
    }

    public int getReplicationDelayMinimumMilliseconds() {
        return replicationDelayMinimumMilliseconds;
    }

    public void setReplicationDelayMinimumMilliseconds(int replicationDelayMinimumMilliseconds) {
        this.replicationDelayMinimumMilliseconds = replicationDelayMinimumMilliseconds;
    }

    public int getReplicationDelayMaximumMilliseconds() {
        return replicationDelayMaximumMilliseconds;
    }

    public void setReplicationDelayMaximumMilliseconds(int replicationDelayMaximumMilliseconds) {
        this.replicationDelayMaximumMilliseconds = replicationDelayMaximumMilliseconds;
    }

    public int getHotPathTimeoutMilliseconds() {
        return hotPathTimeoutMilliseconds;
    }

    public void setHotPathTimeoutMilliseconds(int hotPathTimeoutMilliseconds) {
        this.hotPathTimeoutMilliseconds = hotPathTimeoutMilliseconds;
    }

    public ClusterMode getClusterMode() {
        return clusterMode;
    }

    public void setClusterMode(ClusterMode clusterMode) {
        this.clusterMode = clusterMode;
    }

    public TopologyType getTopologyType() {
        return topologyType;
    }

    public void setTopologyType(TopologyType topologyType) {
        this.topologyType = topologyType;
    }

    public String getStarCenterNodeId() {
        return starCenterNodeId;
    }

    public void setStarCenterNodeId(String starCenterNodeId) {
        this.starCenterNodeId = starCenterNodeId;
    }

    public List<String> getLeaderNodeIds() {
        return leaderNodeIds;
    }

    public void setLeaderNodeIds(List<String> leaderNodeIds) {
        this.leaderNodeIds = leaderNodeIds;
    }

    public Map<String, List<String>> getFollowerAssignmentsByLeaderId() {
        return followerAssignmentsByLeaderId;
    }

    public void setFollowerAssignmentsByLeaderId(Map<String, List<String>> followerAssignmentsByLeaderId) {
        this.followerAssignmentsByLeaderId = followerAssignmentsByLeaderId;
    }

    public List<String> getHomeReplicaNodeIds() {
        return homeReplicaNodeIds;
    }

    public void setHomeReplicaNodeIds(List<String> homeReplicaNodeIds) {
        this.homeReplicaNodeIds = homeReplicaNodeIds;
    }

    public List<String> getSpareNodeIds() {
        return spareNodeIds;
    }

    public void setSpareNodeIds(List<String> spareNodeIds) {
        this.spareNodeIds = spareNodeIds;
    }

    public int getWriteQuorum() {
        return writeQuorum;
    }

    public void setWriteQuorum(int writeQuorum) {
        this.writeQuorum = writeQuorum;
    }

    public int getReadQuorum() {
        return readQuorum;
    }

    public void setReadQuorum(int readQuorum) {
        this.readQuorum = readQuorum;
    }

    public WriteQuorumMode getWriteQuorumMode() {
        return writeQuorumMode;
    }

    public void setWriteQuorumMode(WriteQuorumMode writeQuorumMode) {
        this.writeQuorumMode = writeQuorumMode;
    }
}
