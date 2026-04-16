package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.node.replication.ReplicationCoordinator;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

import java.util.Map;

public class ClientDumpHandler implements NodeMessageHandler {
    private final Map<ClusterMode, ReplicationCoordinator> replicationCoordinatorByClusterMode;
    private final NodeRuntimeState nodeRuntimeState;

    public ClientDumpHandler(Map<ClusterMode, ReplicationCoordinator> replicationCoordinatorByClusterMode,
                             NodeRuntimeState nodeRuntimeState) {
        this.replicationCoordinatorByClusterMode = replicationCoordinatorByClusterMode;
        this.nodeRuntimeState = nodeRuntimeState;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        ReplicationCoordinator replicationCoordinator = replicationCoordinatorByClusterMode.get(nodeRuntimeState.getClusterMode());
        if (replicationCoordinator == null) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.INVALID_MODE, "No coordinator registered for current cluster mode");
        }
        return replicationCoordinator.handleClientDump(requestEnvelope);
    }
}
