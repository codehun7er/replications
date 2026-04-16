package com.codehun7er.node.replication;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.clock.LamportClock;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.SeenOperationRegistry;
import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MultiLeaderReplicationCoordinator implements ReplicationCoordinator {
    private final NodeRuntimeState nodeRuntimeState;
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final LamportClock lamportClock;
    private final TopologyRouter topologyRouter;
    private final SeenOperationRegistry seenOperationRegistry;
    private final TcpRequestClient tcpRequestClient;
    private final ExecutorService replicationExecutorService;

    public MultiLeaderReplicationCoordinator(NodeRuntimeState nodeRuntimeState,
                                              VersionedKeyValueStore versionedKeyValueStore,
                                              LamportClock lamportClock,
                                              TopologyRouter topologyRouter,
                                              SeenOperationRegistry seenOperationRegistry) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.lamportClock = lamportClock;
        this.topologyRouter = topologyRouter;
        this.seenOperationRegistry = seenOperationRegistry;
        this.tcpRequestClient = new TcpRequestClient(2000);
        this.replicationExecutorService = Executors.newCachedThreadPool();
    }

    @Override
    public Envelope handleClientPut(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank() || requestEnvelope.getKey().contains(" ")) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Key must be non-empty and must not contain spaces");
        }

        if (!nodeRuntimeState.isMultiLeader()) {
            Envelope errorResponse = Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.NOT_LEADER_FOR_WRITE, "Write requests are accepted only on leader nodes");
            Set<String> leaderNodeIds = nodeRuntimeState.getLeaderNodeIds();
            if (!leaderNodeIds.isEmpty()) {
                errorResponse.setLeaderNodeId(leaderNodeIds.iterator().next());
            }
            return errorResponse;
        }

        String localNodeId = nodeRuntimeState.getLocalNodeId();
        long lamport = lamportClock.tick();
        String value = requestEnvelope.getValue() == null ? "" : requestEnvelope.getValue();
        String operationId = UUID.randomUUID().toString();
        VersionedValue versionedValue = new VersionedValue(value, lamport, localNodeId, operationId);
        versionedKeyValueStore.putIfWins(requestEnvelope.getKey(), versionedValue);

        seenOperationRegistry.registerIfAbsent(operationId);

        Envelope replicationEnvelope = buildReplicationEnvelope(operationId, localNodeId, localNodeId, requestEnvelope.getKey(), value, lamport, localNodeId);

        List<String> topologyTargets = topologyRouter.getForwardingTargetNodeIds(localNodeId, null, localNodeId);
        for (String targetNodeId : topologyTargets) {
            replicationExecutorService.submit(() -> sendReplicationToNode(replicationEnvelope, targetNodeId));
        }

        List<String> assignedFollowerIds = nodeRuntimeState.getAssignedFollowerIds();
        for (String followerId : assignedFollowerIds) {
            if (!topologyTargets.contains(followerId)) {
                replicationExecutorService.submit(() -> sendReplicationToNode(replicationEnvelope, followerId));
            }
        }

        return Envelope.okResponse(requestEnvelope.getRequestId());
    }

    @Override
    public Envelope handleClientGet(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "GET requires non-empty key");
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setKey(requestEnvelope.getKey());
        VersionedValue versionedValue = versionedKeyValueStore.get(requestEnvelope.getKey());
        if (versionedValue != null) {
            responseEnvelope.setValue(versionedValue.value());
            responseEnvelope.setVersion(new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()));
        }
        return responseEnvelope;
    }

    @Override
    public Envelope handleClientDump(Envelope requestEnvelope) {
        Map<String, VersionedValue> snapshot = versionedKeyValueStore.snapshot();
        Map<String, String> dumpData = new LinkedHashMap<>();
        Map<String, VersionInfo> dumpVersions = new LinkedHashMap<>();
        for (Map.Entry<String, VersionedValue> entry : snapshot.entrySet()) {
            dumpData.put(entry.getKey(), entry.getValue().value());
            dumpVersions.put(entry.getKey(), new VersionInfo(entry.getValue().lamport(), entry.getValue().nodeId()));
        }
        Envelope responseEnvelope = Envelope.dumpResponse(requestEnvelope.getRequestId(), dumpData);
        responseEnvelope.setDumpVersions(dumpVersions);
        responseEnvelope.setConflictCount(versionedKeyValueStore.getConflictCount());
        responseEnvelope.setOverwriteCount(versionedKeyValueStore.getOverwriteCount());
        return responseEnvelope;
    }

    @Override
    public Envelope handleReplicationPut(Envelope replPutEnvelope) {
        forwardReplicationPut(replPutEnvelope);
        Envelope responseEnvelope = Envelope.okResponse(replPutEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setOperationId(replPutEnvelope.getOperationId());
        return responseEnvelope;
    }

    private void forwardReplicationPut(Envelope replPutEnvelope) {
        String operationId = replPutEnvelope.getOperationId();

        if (!seenOperationRegistry.registerIfAbsent(operationId)) {
            return;
        }

        VersionInfo version = replPutEnvelope.getVersion();
        if (version != null) {
            lamportClock.merge(version.getLamport());
        }

        String value = replPutEnvelope.getValue() == null ? "" : replPutEnvelope.getValue();
        if (version != null) {
            VersionedValue versionedValue = new VersionedValue(value, version.getLamport(), version.getNodeId(), operationId);
            versionedKeyValueStore.putIfWins(replPutEnvelope.getKey(), versionedValue);
        }

        String localNodeId = nodeRuntimeState.getLocalNodeId();
        String senderNodeId = replPutEnvelope.getSourceNodeId();
        String originNodeId = replPutEnvelope.getOriginNodeId();

        List<String> topologyTargets = topologyRouter.getForwardingTargetNodeIds(localNodeId, senderNodeId, originNodeId);

        Envelope forwardEnvelope = buildReplicationEnvelope(
                operationId,
                originNodeId,
                localNodeId,
                replPutEnvelope.getKey(),
                value,
                version != null ? version.getLamport() : 0,
                version != null ? version.getNodeId() : originNodeId
        );

        for (String targetNodeId : topologyTargets) {
            replicationExecutorService.submit(() -> sendReplicationToNode(forwardEnvelope, targetNodeId));
        }

        if (nodeRuntimeState.isMultiLeader()) {
            List<String> assignedFollowerIds = nodeRuntimeState.getAssignedFollowerIds();
            for (String followerId : assignedFollowerIds) {
                if (!topologyTargets.contains(followerId)) {
                    replicationExecutorService.submit(() -> sendReplicationToNode(forwardEnvelope, followerId));
                }
            }
        }
    }

    private Envelope buildReplicationEnvelope(String operationId, String originNodeId, String sourceNodeId,
                                               String key, String value, long lamport, String versionNodeId) {
        Envelope envelope = new Envelope();
        envelope.setType(MessageType.REPL_PUT);
        envelope.setOperationType("PUT");
        envelope.setOperationId(operationId);
        envelope.setOriginNodeId(originNodeId);
        envelope.setSourceNodeId(sourceNodeId);
        envelope.setKey(key);
        envelope.setValue(value);
        envelope.setVersion(new VersionInfo(lamport, versionNodeId));
        return envelope;
    }

    private void sendReplicationToNode(Envelope replicationEnvelope, String targetNodeId) {
        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(targetNodeId);
        if (targetEndpoint == null) {
            return;
        }

        try {
            tcpRequestClient.sendRequest(targetEndpoint, replicationEnvelope);
        } catch (IOException ignored) {
        }
    }

    @Override
    public void shutdown() {
        replicationExecutorService.shutdownNow();
    }
}
