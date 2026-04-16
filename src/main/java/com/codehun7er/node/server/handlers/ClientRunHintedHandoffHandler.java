package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.node.leaderless.hint.HintedHandoffService;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

public class ClientRunHintedHandoffHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final HintedHandoffService hintedHandoffService;

    public ClientRunHintedHandoffHandler(NodeRuntimeState nodeRuntimeState, HintedHandoffService hintedHandoffService) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.hintedHandoffService = hintedHandoffService;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        HintedHandoffService.HandoffResult handoffResult;
        if (requestEnvelope.getTargetNodeId() != null && !requestEnvelope.getTargetNodeId().isBlank()) {
            handoffResult = hintedHandoffService.runForTarget(requestEnvelope.getTargetNodeId());
        } else {
            handoffResult = hintedHandoffService.runForAllHomeReplicas();
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setHintsDelivered(handoffResult.deliveredCount());
        responseEnvelope.setHintsFailed(handoffResult.failedCount());
        return responseEnvelope;
    }
}
