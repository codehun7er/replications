package com.codehun7er.node.server.handlers;

import com.codehun7er.common.delay.ReplicationDelayInjector;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.node.leaderless.LeaderlessReplicationCoordinator;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

public class ReplicationWriteHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final LeaderlessReplicationCoordinator leaderlessReplicationCoordinator;

    public ReplicationWriteHandler(NodeRuntimeState nodeRuntimeState,
                                    LeaderlessReplicationCoordinator leaderlessReplicationCoordinator) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.leaderlessReplicationCoordinator = leaderlessReplicationCoordinator;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        ReplicationDelayInjector.applyConfiguredDelay(nodeRuntimeState.getReplicationConfigSnapshot());
        return leaderlessReplicationCoordinator.handleReplicationWrite(requestEnvelope);
    }
}
