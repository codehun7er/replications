package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.KeyValueStore;
import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

public class ClientGetHandler implements NodeMessageHandler {
    private final KeyValueStore keyValueStore;
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final NodeRuntimeState nodeRuntimeState;

    public ClientGetHandler(KeyValueStore keyValueStore, VersionedKeyValueStore versionedKeyValueStore, NodeRuntimeState nodeRuntimeState) {
        this.keyValueStore = keyValueStore;
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.nodeRuntimeState = nodeRuntimeState;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "GET requires non-empty key");
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setKey(requestEnvelope.getKey());

        if (nodeRuntimeState.isMultiMode()) {
            VersionedValue versionedValue = versionedKeyValueStore.get(requestEnvelope.getKey());
            if (versionedValue != null) {
                responseEnvelope.setValue(versionedValue.value());
                responseEnvelope.setVersion(new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()));
            } else {
                responseEnvelope.setValue(null);
            }
        } else {
            responseEnvelope.setValue(keyValueStore.get(requestEnvelope.getKey()));
        }

        return responseEnvelope;
    }
}
