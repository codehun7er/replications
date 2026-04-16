package com.codehun7er.node.replication;

import com.codehun7er.common.protocol.Envelope;

public interface ReplicationCoordinator {
    Envelope handleClientPut(Envelope requestEnvelope);

    Envelope handleClientGet(Envelope requestEnvelope);

    Envelope handleClientDump(Envelope requestEnvelope);

    Envelope handleReplicationPut(Envelope requestEnvelope);

    void shutdown();
}
