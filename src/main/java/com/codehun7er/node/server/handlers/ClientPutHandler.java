package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.node.replication.MultiLeaderReplicationCoordinator;
import com.codehun7er.node.replication.ReplicationCoordinator;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

public class ClientPutHandler implements NodeMessageHandler {
    private final ReplicationCoordinator replicationCoordinator;
    private final MultiLeaderReplicationCoordinator multiLeaderReplicationCoordinator;
    private final NodeRuntimeState nodeRuntimeState;

    public ClientPutHandler(ReplicationCoordinator replicationCoordinator,
                            MultiLeaderReplicationCoordinator multiLeaderReplicationCoordinator,
                            NodeRuntimeState nodeRuntimeState) {
        this.replicationCoordinator = replicationCoordinator;
        this.multiLeaderReplicationCoordinator = multiLeaderReplicationCoordinator;
        this.nodeRuntimeState = nodeRuntimeState;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (nodeRuntimeState.isMultiMode()) {
            return multiLeaderReplicationCoordinator.processClientPut(requestEnvelope);
        }
        return replicationCoordinator.processClientPut(requestEnvelope);
    }
}
