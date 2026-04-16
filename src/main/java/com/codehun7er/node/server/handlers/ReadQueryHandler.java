package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

public class ReadQueryHandler implements NodeMessageHandler {
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final NodeRuntimeState nodeRuntimeState;

    public ReadQueryHandler(VersionedKeyValueStore versionedKeyValueStore, NodeRuntimeState nodeRuntimeState) {
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.nodeRuntimeState = nodeRuntimeState;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "READ_QUERY requires key");
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setType(MessageType.READ_RESPONSE);
        responseEnvelope.setKey(requestEnvelope.getKey());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());

        VersionedValue versionedValue = versionedKeyValueStore.get(requestEnvelope.getKey());
        if (versionedValue != null) {
            responseEnvelope.setValue(versionedValue.value());
            responseEnvelope.setVersion(new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()));
            responseEnvelope.setOperationId(versionedValue.operationId());
        }
        return responseEnvelope;
    }
}
