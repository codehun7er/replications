package com.codehun7er.node.leaderless;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ReadRepairService {
    private final NodeRuntimeState nodeRuntimeState;
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final TcpRequestClient tcpRequestClient;
    private final ExecutorService readRepairExecutorService;

    public ReadRepairService(NodeRuntimeState nodeRuntimeState,
                              VersionedKeyValueStore versionedKeyValueStore,
                              TcpRequestClient tcpRequestClient) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.tcpRequestClient = tcpRequestClient;
        this.readRepairExecutorService = Executors.newSingleThreadExecutor();
    }

    public void scheduleRepair(String key, VersionedValue winningVersionedValue, List<String> staleHomeReplicaNodeIds) {
        if (winningVersionedValue == null || staleHomeReplicaNodeIds.isEmpty()) {
            return;
        }
        nodeRuntimeState.incrementStaleReadCount(staleHomeReplicaNodeIds.size());
        readRepairExecutorService.submit(() -> performReadRepair(key, winningVersionedValue, staleHomeReplicaNodeIds));
    }

    private void performReadRepair(String key, VersionedValue winningVersionedValue, List<String> staleHomeReplicaNodeIds) {
        String winningOperationId = winningVersionedValue.operationId() == null || winningVersionedValue.operationId().isBlank()
                ? UUID.randomUUID().toString()
                : winningVersionedValue.operationId();
        Envelope repairEnvelope = buildReplicationWriteEnvelope(key, winningVersionedValue, winningOperationId);
        for (String staleHomeReplicaNodeId : staleHomeReplicaNodeIds) {
            if (staleHomeReplicaNodeId.equals(nodeRuntimeState.getLocalNodeId())) {
                versionedKeyValueStore.putIfWins(key, winningVersionedValue);
                nodeRuntimeState.incrementReadRepairCount(1);
                continue;
            }
            NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(staleHomeReplicaNodeId);
            if (targetEndpoint == null) {
                continue;
            }
            try {
                Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, repairEnvelope);
                if (responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK) {
                    nodeRuntimeState.incrementReadRepairCount(1);
                }
            } catch (IOException ignored) {
            }
        }
    }

    private Envelope buildReplicationWriteEnvelope(String key, VersionedValue versionedValue, String operationId) {
        Envelope envelope = new Envelope();
        envelope.setType(MessageType.REPL_WRITE);
        envelope.setRequestId(UUID.randomUUID().toString());
        envelope.setClientId(nodeRuntimeState.getLocalNodeId());
        envelope.setOperationId(operationId);
        envelope.setOriginNodeId(versionedValue.nodeId());
        envelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        envelope.setKey(key);
        envelope.setValue(versionedValue.value());
        envelope.setVersion(new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()));
        return envelope;
    }

    public void shutdown() {
        readRepairExecutorService.shutdownNow();
    }
}
