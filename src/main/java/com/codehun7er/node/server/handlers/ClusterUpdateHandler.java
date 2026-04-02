package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.node.replication.PendingReplicationQueue;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

public class ClusterUpdateHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final PendingReplicationQueue pendingReplicationQueue;

    public ClusterUpdateHandler(NodeRuntimeState nodeRuntimeState, PendingReplicationQueue pendingReplicationQueue) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.pendingReplicationQueue = pendingReplicationQueue;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (requestEnvelope.getClusterUpdatePayload() == null) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Cluster update payload is missing");
        }

        try {
            pendingReplicationQueue.clear();
            nodeRuntimeState.applyClusterUpdate(requestEnvelope.getClusterUpdatePayload());
            return Envelope.okResponse(requestEnvelope.getRequestId());
        } catch (IllegalArgumentException illegalArgumentException) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, illegalArgumentException.getMessage());
        }
    }
}
