package com.codehun7er.node.server.handlers;

import com.codehun7er.common.delay.ReplicationDelayInjector;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.node.replication.ReplicationCoordinator;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

import java.util.Map;

public class ReplicationPutHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final Map<ClusterMode, ReplicationCoordinator> replicationCoordinatorByClusterMode;

    public ReplicationPutHandler(NodeRuntimeState nodeRuntimeState,
                                  Map<ClusterMode, ReplicationCoordinator> replicationCoordinatorByClusterMode) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.replicationCoordinatorByClusterMode = replicationCoordinatorByClusterMode;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (requestEnvelope.getOperationId() == null || requestEnvelope.getOperationId().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Replication request requires operationId");
        }

        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Replication request requires key");
        }

        ReplicationDelayInjector.applyConfiguredDelay(nodeRuntimeState.getReplicationConfigSnapshot());

        ReplicationCoordinator replicationCoordinator = replicationCoordinatorByClusterMode.get(nodeRuntimeState.getClusterMode());
        if (replicationCoordinator == null) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.INVALID_MODE, "No coordinator registered for current cluster mode");
        }
        return replicationCoordinator.handleReplicationPut(requestEnvelope);
    }
}
