package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.node.leaderless.merkle.ClusterAntiEntropyService;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

public class ClientRunAntiEntropyHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final ClusterAntiEntropyService clusterAntiEntropyService;

    public ClientRunAntiEntropyHandler(NodeRuntimeState nodeRuntimeState,
                                        ClusterAntiEntropyService clusterAntiEntropyService) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.clusterAntiEntropyService = clusterAntiEntropyService;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        ClusterAntiEntropyService.AntiEntropyResult antiEntropyResult = clusterAntiEntropyService.runClusterWidePass();
        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setAntiEntropyRecoveredKeys(antiEntropyResult.recoveredKeys());
        return responseEnvelope;
    }
}
