package com.codehun7er.node.replication;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.KeyValueStore;
import com.codehun7er.node.storage.SeenOperationRegistry;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class SingleLeaderReplicationCoordinator implements ReplicationCoordinator {
    private final NodeRuntimeState nodeRuntimeState;
    private final KeyValueStore keyValueStore;
    private final PendingReplicationQueue pendingReplicationQueue;
    private final SeenOperationRegistry seenOperationRegistry;
    private final TcpRequestClient tcpRequestClient;
    private final ExecutorService replicationAttemptExecutorService;

    public SingleLeaderReplicationCoordinator(NodeRuntimeState nodeRuntimeState,
                                              KeyValueStore keyValueStore,
                                              PendingReplicationQueue pendingReplicationQueue,
                                              SeenOperationRegistry seenOperationRegistry) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.keyValueStore = keyValueStore;
        this.pendingReplicationQueue = pendingReplicationQueue;
        this.seenOperationRegistry = seenOperationRegistry;
        this.tcpRequestClient = new TcpRequestClient(2000);
        this.replicationAttemptExecutorService = Executors.newCachedThreadPool();
    }

    @Override
    public Envelope handleClientPut(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank() || requestEnvelope.getKey().contains(" ")) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Key must be non-empty and must not contain spaces");
        }

        if (!nodeRuntimeState.isLeader()) {
            Envelope errorResponse = Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.NOT_LEADER, "Write requests are accepted only on leader");
            errorResponse.setLeaderNodeId(nodeRuntimeState.getLeaderNodeId());
            return errorResponse;
        }

        String value = requestEnvelope.getValue() == null ? "" : requestEnvelope.getValue();
        keyValueStore.put(requestEnvelope.getKey(), value);
        ReplicationConfig replicationConfig = nodeRuntimeState.getReplicationConfigSnapshot();
        List<NodeEndpoint> followerEndpoints = nodeRuntimeState.getFollowerEndpointsSnapshot();
        Set<String> followerNodeIds = new LinkedHashSet<>();
        for (NodeEndpoint followerEndpoint : followerEndpoints) {
            followerNodeIds.add(followerEndpoint.getNodeId());
        }

        String operationId = UUID.randomUUID().toString();
        ReplicationOperationStatus replicationOperationStatus = new ReplicationOperationStatus(
                operationId,
                requestEnvelope.getKey(),
                value,
                followerNodeIds,
                replicationConfig.getRequiredFollowerAcksForTargetReplicationFactor(),
                replicationConfig.getRequiredFollowerAcksForHotPath()
        );
        pendingReplicationQueue.registerOperation(replicationOperationStatus);

        for (NodeEndpoint followerEndpoint : followerEndpoints) {
            replicationAttemptExecutorService.submit(() -> attemptReplicationToFollower(replicationOperationStatus, followerEndpoint));
        }

        if (replicationConfig.getReplicationMode() == ReplicationMode.ASYNC) {
            return Envelope.okResponse(requestEnvelope.getRequestId());
        }

        boolean hotPathSucceeded = replicationOperationStatus.awaitHotPathQuorum(replicationConfig.getHotPathTimeoutMilliseconds());
        if (hotPathSucceeded) {
            return Envelope.okResponse(requestEnvelope.getRequestId());
        }

        return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.NOT_ENOUGH_REPLICAS, "Not enough follower acknowledgements before timeout");
    }

    @Override
    public Envelope handleClientGet(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "GET requires non-empty key");
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setKey(requestEnvelope.getKey());
        responseEnvelope.setValue(keyValueStore.get(requestEnvelope.getKey()));
        return responseEnvelope;
    }

    @Override
    public Envelope handleClientDump(Envelope requestEnvelope) {
        return Envelope.dumpResponse(requestEnvelope.getRequestId(), keyValueStore.snapshot());
    }

    @Override
    public Envelope handleReplicationPut(Envelope requestEnvelope) {
        if (seenOperationRegistry.registerIfAbsent(requestEnvelope.getOperationId())) {
            keyValueStore.put(requestEnvelope.getKey(), requestEnvelope.getValue() == null ? "" : requestEnvelope.getValue());
        }
        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setOperationId(requestEnvelope.getOperationId());
        return responseEnvelope;
    }

    public void attemptReplicationToFollower(ReplicationOperationStatus replicationOperationStatus, NodeEndpoint followerEndpoint) {
        Envelope replicationEnvelope = new Envelope();
        replicationEnvelope.setType(MessageType.REPL_PUT);
        replicationEnvelope.setOperationType("PUT");
        replicationEnvelope.setOriginNodeId(nodeRuntimeState.getLocalNodeId());
        replicationEnvelope.setOperationId(replicationOperationStatus.getOperationId());
        replicationEnvelope.setKey(replicationOperationStatus.getKey());
        replicationEnvelope.setValue(replicationOperationStatus.getValue());

        try {
            Envelope responseEnvelope = tcpRequestClient.sendRequest(followerEndpoint, replicationEnvelope);
            if (responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK) {
                pendingReplicationQueue.acknowledgeReplication(replicationOperationStatus.getOperationId(), followerEndpoint.getNodeId());
            }
        } catch (IOException ignoredException) {
        }
    }

    public void retryPendingReplicationToFollower(PendingReplicationQueue.PendingFollowerOperation pendingFollowerOperation) {
        NodeEndpoint followerEndpoint = nodeRuntimeState.getNodeEndpoint(pendingFollowerOperation.followerNodeId());
        if (followerEndpoint == null) {
            pendingReplicationQueue.removeOperation(pendingFollowerOperation.replicationOperationStatus().getOperationId());
            return;
        }

        attemptReplicationToFollower(pendingFollowerOperation.replicationOperationStatus(), followerEndpoint);
    }

    @Override
    public void shutdown() {
        replicationAttemptExecutorService.shutdownNow();
    }
}
