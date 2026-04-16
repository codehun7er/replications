package com.codehun7er.node.server.handlers;

import com.codehun7er.common.delay.ReplicationDelayInjector;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.leaderless.hint.HintRecord;
import com.codehun7er.node.leaderless.hint.HintStore;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.SeenOperationRegistry;
import com.codehun7er.node.storage.VersionedValue;

public class HintedHandoffTransferHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final HintStore hintStore;
    private final SeenOperationRegistry seenOperationRegistry;

    public HintedHandoffTransferHandler(NodeRuntimeState nodeRuntimeState,
                                         HintStore hintStore,
                                         SeenOperationRegistry seenOperationRegistry) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.hintStore = hintStore;
        this.seenOperationRegistry = seenOperationRegistry;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (requestEnvelope.getOperationId() == null || requestEnvelope.getOperationId().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "HINTED_HANDOFF_TRANSFER requires operationId");
        }
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "HINTED_HANDOFF_TRANSFER requires key");
        }
        VersionInfo versionInfo = requestEnvelope.getVersion();
        if (versionInfo == null || versionInfo.getNodeId() == null) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "HINTED_HANDOFF_TRANSFER requires version");
        }
        if (requestEnvelope.getIntendedHomeNodeId() == null || requestEnvelope.getIntendedHomeNodeId().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "HINTED_HANDOFF_TRANSFER requires intendedHomeNodeId");
        }

        ReplicationDelayInjector.applyConfiguredDelay(nodeRuntimeState.getReplicationConfigSnapshot());

        if (seenOperationRegistry.registerIfAbsent(requestEnvelope.getOperationId())) {
            String originalOperationId = requestEnvelope.getPayloadOperationId() == null
                    ? requestEnvelope.getOperationId()
                    : requestEnvelope.getPayloadOperationId();
            VersionedValue versionedValue = new VersionedValue(
                    requestEnvelope.getValue() == null ? "" : requestEnvelope.getValue(),
                    versionInfo.getLamport(),
                    versionInfo.getNodeId(),
                    originalOperationId);
            HintRecord hintRecord = new HintRecord(
                    originalOperationId,
                    requestEnvelope.getKey(),
                    versionedValue,
                    requestEnvelope.getIntendedHomeNodeId());
            hintStore.store(hintRecord);
            nodeRuntimeState.incrementHintsCreatedCount(1);
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setType(MessageType.HINTED_HANDOFF_ACK);
        responseEnvelope.setOperationId(requestEnvelope.getOperationId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        return responseEnvelope;
    }
}
