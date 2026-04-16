package com.codehun7er.integration;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.ClusterUpdatePayload;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.node.NodeApplication;
import com.codehun7er.node.replication.ReplicationMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class LeaderlessReplicationIntegrationTest {
    private final List<NodeApplication> startedNodeApplications = new ArrayList<>();
    private final TcpRequestClient tcpRequestClient = new TcpRequestClient(2000);

    @AfterEach
    void tearDown() {
        for (NodeApplication startedNodeApplication : startedNodeApplications) {
            startedNodeApplication.stop();
        }
        startedNodeApplications.clear();
    }

    @Test
    void strictQuorumWriteShouldApplyToAllFiveHomeReplicas() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();
        broadcastLeaderlessClusterUpdate(clusterHandles, 3, 3, WriteQuorumMode.STRICT, 0, 0);

        Envelope putResponse = sendPut(clusterHandles.homeReplicaEndpoints().get(0), "quorum-key", "quorum-value");
        assertThat(putResponse.getStatus()).isEqualTo(StatusCode.OK);

        for (NodeEndpoint homeReplicaEndpoint : clusterHandles.homeReplicaEndpoints()) {
            boolean valueApplied = waitUntilValueAppears(homeReplicaEndpoint, "quorum-key", "quorum-value", 2000);
            assertThat(valueApplied)
                    .as("value must land on home replica %s", homeReplicaEndpoint.getNodeId())
                    .isTrue();
        }
    }

    @Test
    void shouldRejectClusterUpdateWhenQuorumSumDoesNotExceedN() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();

        ClusterUpdatePayload payload = buildLeaderlessPayload(clusterHandles, 2, 2, WriteQuorumMode.STRICT, 0, 0);
        Envelope response = sendClusterUpdate(clusterHandles.homeReplicaEndpoints().get(0), payload);

        assertThat(response.getStatus()).isEqualTo(StatusCode.ERROR);

        assertThat(response.getErrorCode()).isEqualTo(ErrorCode.BAD_REQUEST);
        assertThat(response.getErrorMessage()).contains("W + R > 5");
    }

    @Test
    void readQuorumShouldReturnWinningVersionAndScheduleReadRepair() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();

        broadcastLeaderlessClusterUpdate(clusterHandles, 3, 3, WriteQuorumMode.STRICT, 400, 400);

        NodeEndpoint coordinatorEndpoint = clusterHandles.homeReplicaEndpoints().get(0);
        Envelope putResponse = sendPut(coordinatorEndpoint, "repair-key", "repair-value");
        assertThat(putResponse.getStatus()).isEqualTo(StatusCode.OK);

        NodeEndpoint readCoordinatorEndpoint = clusterHandles.homeReplicaEndpoints().get(2);
        Envelope getResponse = sendGet(readCoordinatorEndpoint, "repair-key");
        assertThat(getResponse.getStatus()).isEqualTo(StatusCode.OK);
        assertThat(getResponse.getValue()).isEqualTo("repair-value");

        for (NodeEndpoint homeReplicaEndpoint : clusterHandles.homeReplicaEndpoints()) {
            boolean valueApplied = waitUntilValueAppears(homeReplicaEndpoint, "repair-key", "repair-value", 3000);
            assertThat(valueApplied).isTrue();
        }
    }

    @Test
    void readQuorumShouldFailWhenTooManyHomeReplicasAreUnreachable() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();
        broadcastLeaderlessClusterUpdate(clusterHandles, 3, 4, WriteQuorumMode.STRICT, 0, 0);

        Envelope putResponse = sendPut(clusterHandles.homeReplicaEndpoints().get(0), "availability-key", "availability-value");
        assertThat(putResponse.getStatus()).isEqualTo(StatusCode.OK);

        stopNodeByEndpoint(clusterHandles.homeReplicaEndpoints().get(3));
        stopNodeByEndpoint(clusterHandles.homeReplicaEndpoints().get(4));

        Envelope getResponse = sendGet(clusterHandles.homeReplicaEndpoints().get(0), "availability-key");
        assertThat(getResponse.getStatus()).isEqualTo(StatusCode.ERROR);
        assertThat(getResponse.getErrorCode()).isEqualTo(ErrorCode.NOT_ENOUGH_REPLICAS);
    }

    @Test
    void sloppyQuorumShouldStoreHintOnSpareAndDeliverItOnDemand() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();

        broadcastLeaderlessClusterUpdate(clusterHandles, 5, 1, WriteQuorumMode.SLOPPY, 0, 0);

        NodeEndpoint downedHomeEndpoint = clusterHandles.homeReplicaEndpoints().get(4);
        stopNodeByEndpoint(downedHomeEndpoint);

        Envelope putResponse = sendPut(clusterHandles.homeReplicaEndpoints().get(0), "sloppy-key", "sloppy-value");
        assertThat(putResponse.getStatus()).isEqualTo(StatusCode.OK);

        NodeApplication spareOneApplication = findStartedNodeApplication(clusterHandles.spareEndpoints().get(0).getNodeId());
        NodeApplication spareTwoApplication = findStartedNodeApplication(clusterHandles.spareEndpoints().get(1).getNodeId());
        int totalSpareHints = spareOneApplication.getHintStore().totalHintCount() + spareTwoApplication.getHintStore().totalHintCount();
        assertThat(totalSpareHints).isEqualTo(1);

        NodeEndpoint revivedHomeEndpoint = startNode(downedHomeEndpoint.getNodeId(), downedHomeEndpoint.getPort());

        LeaderlessClusterHandles revivedClusterHandles = new LeaderlessClusterHandles(
                replaceEndpoint(clusterHandles.homeReplicaEndpoints(), 4, revivedHomeEndpoint),
                clusterHandles.spareEndpoints());
        broadcastLeaderlessClusterUpdate(revivedClusterHandles, 5, 1, WriteQuorumMode.SLOPPY, 0, 0);

        spareOneApplication.getHintedHandoffService().runForAllHomeReplicas();
        spareTwoApplication.getHintedHandoffService().runForAllHomeReplicas();

        boolean valueApplied = waitUntilValueAppears(revivedHomeEndpoint, "sloppy-key", "sloppy-value", 2000);
        assertThat(valueApplied).isTrue();

        assertThat(spareOneApplication.getHintStore().totalHintCount()).isZero();
        assertThat(spareTwoApplication.getHintStore().totalHintCount()).isZero();
    }

    @Test
    void strictQuorumShouldFailWhenHomeReplicaIsDownEvenIfSpareIsAvailable() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();
        broadcastLeaderlessClusterUpdate(clusterHandles, 5, 1, WriteQuorumMode.STRICT, 0, 0);

        stopNodeByEndpoint(clusterHandles.homeReplicaEndpoints().get(4));

        Envelope putResponse = sendPut(clusterHandles.homeReplicaEndpoints().get(0), "strict-no-hint-key", "strict-no-hint-value");
        assertThat(putResponse.getStatus()).isEqualTo(StatusCode.ERROR);
        assertThat(putResponse.getErrorCode()).isEqualTo(ErrorCode.NOT_ENOUGH_REPLICAS);
    }

    @Test
    void clusterWideAntiEntropyShouldConvergeDivergentHomeReplicas() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();
        broadcastLeaderlessClusterUpdate(clusterHandles, 3, 3, WriteQuorumMode.STRICT, 0, 0);

        Envelope baselinePut = sendPut(clusterHandles.homeReplicaEndpoints().get(0), "converge-key", "baseline");
        assertThat(baselinePut.getStatus()).isEqualTo(StatusCode.OK);
        for (NodeEndpoint homeReplicaEndpoint : clusterHandles.homeReplicaEndpoints()) {
            assertThat(waitUntilValueAppears(homeReplicaEndpoint, "converge-key", "baseline", 1500)).isTrue();
        }

        NodeApplication firstHomeNodeApplication = findStartedNodeApplication(clusterHandles.homeReplicaEndpoints().get(0).getNodeId());
        firstHomeNodeApplication.getVersionedKeyValueStoreForTest().putIfWins("converge-key",
                new com.codehun7er.node.storage.VersionedValue("repaired", 999L, clusterHandles.homeReplicaEndpoints().get(0).getNodeId()));

        String rootBefore = fetchMerkleRoot(clusterHandles.homeReplicaEndpoints().get(0));
        String otherRootBefore = fetchMerkleRoot(clusterHandles.homeReplicaEndpoints().get(1));
        assertThat(rootBefore).isNotEqualTo(otherRootBefore);

        Envelope antiEntropyResponse = sendClientCommand(clusterHandles.homeReplicaEndpoints().get(0), MessageType.CLIENT_RUN_ANTI_ENTROPY);
        assertThat(antiEntropyResponse.getStatus()).isEqualTo(StatusCode.OK);

        for (NodeEndpoint homeReplicaEndpoint : clusterHandles.homeReplicaEndpoints()) {
            boolean valueApplied = waitUntilValueAppears(homeReplicaEndpoint, "converge-key", "repaired", 3000);
            assertThat(valueApplied)
                    .as("home replica %s must converge to the newer value", homeReplicaEndpoint.getNodeId())
                    .isTrue();
        }
    }

    @Test
    void wipedHomeReplicaShouldRecoverViaClusterAntiEntropy() throws Exception {
        LeaderlessClusterHandles clusterHandles = startSevenNodeCluster();
        broadcastLeaderlessClusterUpdate(clusterHandles, 3, 3, WriteQuorumMode.STRICT, 0, 0);

        NodeEndpoint coordinatorEndpoint = clusterHandles.homeReplicaEndpoints().get(0);
        for (int keyIndex = 0; keyIndex < 20; keyIndex++) {
            Envelope putResponse = sendPut(coordinatorEndpoint, "recovery-key-" + keyIndex, "value-" + keyIndex);
            assertThat(putResponse.getStatus()).isEqualTo(StatusCode.OK);
        }

        NodeEndpoint targetHomeEndpoint = clusterHandles.homeReplicaEndpoints().get(2);
        for (int keyIndex = 0; keyIndex < 20; keyIndex++) {
            assertThat(waitUntilValueAppears(targetHomeEndpoint, "recovery-key-" + keyIndex, "value-" + keyIndex, 1500)).isTrue();
        }

        Envelope wipeResponse = sendClientCommand(targetHomeEndpoint, MessageType.CLIENT_WIPE_DATA);
        assertThat(wipeResponse.getStatus()).isEqualTo(StatusCode.OK);
        Envelope postWipeDump = sendClientCommand(targetHomeEndpoint, MessageType.CLIENT_DUMP);
        assertThat(postWipeDump.getDumpData()).isNullOrEmpty();

        Envelope antiEntropyResponse = sendClientCommand(clusterHandles.homeReplicaEndpoints().get(0), MessageType.CLIENT_RUN_ANTI_ENTROPY);
        assertThat(antiEntropyResponse.getStatus()).isEqualTo(StatusCode.OK);

        for (int keyIndex = 0; keyIndex < 20; keyIndex++) {
            boolean recovered = waitUntilValueAppears(targetHomeEndpoint, "recovery-key-" + keyIndex, "value-" + keyIndex, 3000);
            assertThat(recovered)
                    .as("recovery-key-%d must be restored on %s", keyIndex, targetHomeEndpoint.getNodeId())
                    .isTrue();
        }
    }

    @Test
    void shouldKeepSingleLeaderModeFunctionalAfterLeaderlessChanges() throws Exception {
        NodeEndpoint nodeA = startNode("hw2-a");
        NodeEndpoint nodeB = startNode("hw2-b");
        NodeEndpoint nodeC = startNode("hw2-c");

        Map<String, NodeEndpoint> nodesById = mapNodes(nodeA, nodeB, nodeC);
        broadcastSingleLeaderClusterUpdate(nodesById, "hw2-a");

        Envelope putResponse = sendPut(nodeA, "single-key", "single-value");
        assertThat(putResponse.getStatus()).isEqualTo(StatusCode.OK);

        boolean followerCaughtUp = waitUntilValueAppears(nodeB, "single-key", "single-value", 2000);
        assertThat(followerCaughtUp).isTrue();

        Envelope followerPutResponse = sendPut(nodeB, "reject-key", "reject-value");
        assertThat(followerPutResponse.getStatus()).isEqualTo(StatusCode.ERROR);
        assertThat(followerPutResponse.getErrorCode()).isEqualTo(ErrorCode.NOT_LEADER);
    }

    private LeaderlessClusterHandles startSevenNodeCluster() throws IOException {
        List<NodeEndpoint> homeReplicaEndpoints = new ArrayList<>();
        for (int replicaIndex = 1; replicaIndex <= 5; replicaIndex++) {
            homeReplicaEndpoints.add(startNode("h" + replicaIndex));
        }
        List<NodeEndpoint> spareEndpoints = new ArrayList<>();
        for (int spareIndex = 1; spareIndex <= 2; spareIndex++) {
            spareEndpoints.add(startNode("s" + spareIndex));
        }
        return new LeaderlessClusterHandles(homeReplicaEndpoints, spareEndpoints);
    }

    private void broadcastLeaderlessClusterUpdate(LeaderlessClusterHandles clusterHandles,
                                                   int writeQuorum,
                                                   int readQuorum,
                                                   WriteQuorumMode writeQuorumMode,
                                                   int delayMinimumMilliseconds,
                                                   int delayMaximumMilliseconds) throws IOException {
        ClusterUpdatePayload payload = buildLeaderlessPayload(clusterHandles, writeQuorum, readQuorum,
                writeQuorumMode, delayMinimumMilliseconds, delayMaximumMilliseconds);
        for (NodeEndpoint nodeEndpoint : allClusterEndpoints(clusterHandles)) {
            Envelope updateResponse = sendClusterUpdate(nodeEndpoint, payload);
            assertThat(updateResponse.getStatus())
                    .as("cluster update to %s", nodeEndpoint.getNodeId())
                    .isEqualTo(StatusCode.OK);
        }
    }

    private ClusterUpdatePayload buildLeaderlessPayload(LeaderlessClusterHandles clusterHandles,
                                                         int writeQuorum,
                                                         int readQuorum,
                                                         WriteQuorumMode writeQuorumMode,
                                                         int delayMinimumMilliseconds,
                                                         int delayMaximumMilliseconds) {
        ClusterUpdatePayload payload = new ClusterUpdatePayload();
        Map<String, NodeEndpoint> nodesById = new LinkedHashMap<>();
        for (NodeEndpoint nodeEndpoint : allClusterEndpoints(clusterHandles)) {
            nodesById.put(nodeEndpoint.getNodeId(), nodeEndpoint);
        }
        payload.setNodesById(nodesById);
        payload.setClusterMode(ClusterMode.LEADERLESS);
        payload.setReplicationMode(ReplicationMode.ASYNC);
        payload.setReplicationFactor(1);
        payload.setSemiSyncAcknowledgements(1);
        payload.setHotPathTimeoutMilliseconds(2000);
        payload.setReplicationDelayMinimumMilliseconds(delayMinimumMilliseconds);
        payload.setReplicationDelayMaximumMilliseconds(delayMaximumMilliseconds);
        payload.setHomeReplicaNodeIds(nodeIds(clusterHandles.homeReplicaEndpoints()));
        payload.setSpareNodeIds(nodeIds(clusterHandles.spareEndpoints()));
        payload.setWriteQuorum(writeQuorum);
        payload.setReadQuorum(readQuorum);
        payload.setWriteQuorumMode(writeQuorumMode);
        return payload;
    }

    private void broadcastSingleLeaderClusterUpdate(Map<String, NodeEndpoint> nodesById, String leaderNodeId) throws IOException {
        ClusterUpdatePayload payload = new ClusterUpdatePayload();
        payload.setNodesById(new LinkedHashMap<>(nodesById));
        payload.setLeaderNodeId(leaderNodeId);
        payload.setClusterMode(ClusterMode.SINGLE);
        payload.setReplicationMode(ReplicationMode.ASYNC);
        payload.setReplicationFactor(3);
        payload.setSemiSyncAcknowledgements(1);
        payload.setHotPathTimeoutMilliseconds(800);
        payload.setReplicationDelayMinimumMilliseconds(0);
        payload.setReplicationDelayMaximumMilliseconds(0);

        for (NodeEndpoint nodeEndpoint : nodesById.values()) {
            Envelope updateResponse = sendClusterUpdate(nodeEndpoint, payload);
            assertThat(updateResponse.getStatus()).isEqualTo(StatusCode.OK);
        }
    }

    private Envelope sendClusterUpdate(NodeEndpoint targetEndpoint, ClusterUpdatePayload payload) throws IOException {
        Envelope envelope = new Envelope();
        envelope.setRequestId(UUID.randomUUID().toString());
        envelope.setClientId("test-controller");
        envelope.setType(MessageType.CLUSTER_UPDATE);
        envelope.setClusterUpdatePayload(payload);
        return tcpRequestClient.sendRequest(targetEndpoint, envelope);
    }

    private Envelope sendPut(NodeEndpoint targetEndpoint, String key, String value) throws IOException {
        Envelope envelope = new Envelope();
        envelope.setRequestId(UUID.randomUUID().toString());
        envelope.setClientId("test-client");
        envelope.setType(MessageType.CLIENT_PUT);
        envelope.setKey(key);
        envelope.setValue(value);
        return tcpRequestClient.sendRequest(targetEndpoint, envelope);
    }

    private Envelope sendClientCommand(NodeEndpoint targetEndpoint, MessageType messageType) throws IOException {
        Envelope envelope = new Envelope();
        envelope.setRequestId(UUID.randomUUID().toString());
        envelope.setClientId("test-client");
        envelope.setType(messageType);
        return tcpRequestClient.sendRequest(targetEndpoint, envelope);
    }

    private String fetchMerkleRoot(NodeEndpoint targetEndpoint) throws IOException {
        Envelope envelope = new Envelope();
        envelope.setRequestId(UUID.randomUUID().toString());
        envelope.setClientId("test-client");
        envelope.setType(MessageType.MERKLE_ROOT_REQUEST);
        Envelope response = tcpRequestClient.sendRequest(targetEndpoint, envelope);
        return response.getMerkleRootHash();
    }

    private Envelope sendGet(NodeEndpoint targetEndpoint, String key) throws IOException {
        Envelope envelope = new Envelope();
        envelope.setRequestId(UUID.randomUUID().toString());
        envelope.setClientId("test-client");
        envelope.setType(MessageType.CLIENT_GET);
        envelope.setKey(key);
        return tcpRequestClient.sendRequest(targetEndpoint, envelope);
    }

    private boolean waitUntilValueAppears(NodeEndpoint targetEndpoint, String key, String expectedValue, long timeoutMilliseconds) throws IOException, InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMilliseconds;
        while (System.currentTimeMillis() < deadline) {
            Envelope responseEnvelope = sendGet(targetEndpoint, key);
            if (responseEnvelope.getStatus() == StatusCode.OK && expectedValue.equals(responseEnvelope.getValue())) {
                return true;
            }
            Thread.sleep(50);
        }
        return false;
    }

    private NodeEndpoint startNode(String nodeId) throws IOException {
        return startNode(nodeId, nextFreePort());
    }

    private NodeEndpoint startNode(String nodeId, int port) throws IOException {
        NodeApplication nodeApplication = new NodeApplication(nodeId, "127.0.0.1", port);
        nodeApplication.start();
        startedNodeApplications.add(nodeApplication);
        return new NodeEndpoint(nodeId, "127.0.0.1", port);
    }

    private NodeApplication findStartedNodeApplication(String nodeId) {
        for (NodeApplication startedNodeApplication : startedNodeApplications) {
            if (startedNodeApplication.getNodeRuntimeState().getLocalNodeId().equals(nodeId)) {
                return startedNodeApplication;
            }
        }
        throw new IllegalStateException("No started NodeApplication for nodeId=" + nodeId);
    }

    private List<NodeEndpoint> replaceEndpoint(List<NodeEndpoint> endpoints, int index, NodeEndpoint replacement) {
        List<NodeEndpoint> copy = new ArrayList<>(endpoints);
        copy.set(index, replacement);
        return copy;
    }

    private void stopNodeByEndpoint(NodeEndpoint endpointToStop) {
        NodeApplication matchingNodeApplication = null;
        for (NodeApplication startedNodeApplication : startedNodeApplications) {
            if (startedNodeApplication.getNodeRuntimeState().getLocalNodeId().equals(endpointToStop.getNodeId())) {
                matchingNodeApplication = startedNodeApplication;
                break;
            }
        }
        if (matchingNodeApplication != null) {
            matchingNodeApplication.stop();
            startedNodeApplications.remove(matchingNodeApplication);
        }
    }

    private Map<String, NodeEndpoint> mapNodes(NodeEndpoint... nodeEndpoints) {
        Map<String, NodeEndpoint> nodesById = new LinkedHashMap<>();
        for (NodeEndpoint nodeEndpoint : nodeEndpoints) {
            nodesById.put(nodeEndpoint.getNodeId(), nodeEndpoint);
        }
        return nodesById;
    }

    private List<NodeEndpoint> allClusterEndpoints(LeaderlessClusterHandles clusterHandles) {
        List<NodeEndpoint> allEndpoints = new ArrayList<>(clusterHandles.homeReplicaEndpoints());
        allEndpoints.addAll(clusterHandles.spareEndpoints());
        return allEndpoints;
    }

    private List<String> nodeIds(List<NodeEndpoint> endpoints) {
        List<String> ids = new ArrayList<>(endpoints.size());
        for (NodeEndpoint endpoint : endpoints) {
            ids.add(endpoint.getNodeId());
        }
        return ids;
    }

    private int nextFreePort() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(0)) {
            return serverSocket.getLocalPort();
        }
    }

    private record LeaderlessClusterHandles(List<NodeEndpoint> homeReplicaEndpoints, List<NodeEndpoint> spareEndpoints) {
    }
}
