package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.node.leaderless.NodeDataWiper;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

public class ClientWipeDataHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final NodeDataWiper nodeDataWiper;

    public ClientWipeDataHandler(NodeRuntimeState nodeRuntimeState, NodeDataWiper nodeDataWiper) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.nodeDataWiper = nodeDataWiper;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        nodeDataWiper.wipeAll();
        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        return responseEnvelope;
    }
}
