package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.VersionedKeyValueStore;

public class ClientResetMetricsHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final VersionedKeyValueStore versionedKeyValueStore;

    public ClientResetMetricsHandler(NodeRuntimeState nodeRuntimeState, VersionedKeyValueStore versionedKeyValueStore) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.versionedKeyValueStore = versionedKeyValueStore;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        nodeRuntimeState.resetLeaderlessMetrics();
        versionedKeyValueStore.resetMetrics();
        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        return responseEnvelope;
    }
}
