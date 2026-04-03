package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.node.replication.MultiLeaderReplicationCoordinator;
import com.codehun7er.node.replication.ReplicationConfig;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.KeyValueStore;
import com.codehun7er.node.storage.SeenOperationRegistry;

import java.util.concurrent.ThreadLocalRandom;

public class ReplicationPutHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final KeyValueStore keyValueStore;
    private final SeenOperationRegistry seenOperationRegistry;
    private final MultiLeaderReplicationCoordinator multiLeaderReplicationCoordinator;

    public ReplicationPutHandler(NodeRuntimeState nodeRuntimeState, KeyValueStore keyValueStore,
                                  SeenOperationRegistry seenOperationRegistry,
                                  MultiLeaderReplicationCoordinator multiLeaderReplicationCoordinator) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.keyValueStore = keyValueStore;
        this.seenOperationRegistry = seenOperationRegistry;
        this.multiLeaderReplicationCoordinator = multiLeaderReplicationCoordinator;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (requestEnvelope.getOperationId() == null || requestEnvelope.getOperationId().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Replication request requires operationId");
        }

        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Replication request requires key");
        }

        applyFollowerDelay();

        if (nodeRuntimeState.isMultiMode()) {
            multiLeaderReplicationCoordinator.forwardReplicationPut(requestEnvelope);
        } else {
            if (seenOperationRegistry.registerIfAbsent(requestEnvelope.getOperationId())) {
                keyValueStore.put(requestEnvelope.getKey(), requestEnvelope.getValue() == null ? "" : requestEnvelope.getValue());
            }
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setOperationId(requestEnvelope.getOperationId());
        return responseEnvelope;
    }

    private void applyFollowerDelay() {
        ReplicationConfig replicationConfig = nodeRuntimeState.getReplicationConfigSnapshot();
        int minimumDelayMilliseconds = replicationConfig.getReplicationDelayMinimumMilliseconds();
        int maximumDelayMilliseconds = replicationConfig.getReplicationDelayMaximumMilliseconds();
        if (maximumDelayMilliseconds <= 0) {
            return;
        }

        int randomDelayMilliseconds;
        if (minimumDelayMilliseconds == maximumDelayMilliseconds) {
            randomDelayMilliseconds = minimumDelayMilliseconds;
        } else {
            randomDelayMilliseconds = ThreadLocalRandom.current().nextInt(minimumDelayMilliseconds, maximumDelayMilliseconds + 1);
        }

        try {
            Thread.sleep(randomDelayMilliseconds);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
        }
    }
}
