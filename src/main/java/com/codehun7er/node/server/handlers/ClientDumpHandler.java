package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.KeyValueStore;
import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

import java.util.LinkedHashMap;
import java.util.Map;

public class ClientDumpHandler implements NodeMessageHandler {
    private final KeyValueStore keyValueStore;
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final NodeRuntimeState nodeRuntimeState;

    public ClientDumpHandler(KeyValueStore keyValueStore, VersionedKeyValueStore versionedKeyValueStore, NodeRuntimeState nodeRuntimeState) {
        this.keyValueStore = keyValueStore;
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.nodeRuntimeState = nodeRuntimeState;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        if (nodeRuntimeState.isMultiMode()) {
            Map<String, VersionedValue> snapshot = versionedKeyValueStore.snapshot();
            Map<String, String> dumpData = new LinkedHashMap<>();
            Map<String, VersionInfo> dumpVersions = new LinkedHashMap<>();
            for (Map.Entry<String, VersionedValue> entry : snapshot.entrySet()) {
                dumpData.put(entry.getKey(), entry.getValue().value());
                dumpVersions.put(entry.getKey(), new VersionInfo(entry.getValue().lamport(), entry.getValue().nodeId()));
            }
            Envelope responseEnvelope = Envelope.dumpResponse(requestEnvelope.getRequestId(), dumpData);
            responseEnvelope.setDumpVersions(dumpVersions);
            responseEnvelope.setConflictCount(versionedKeyValueStore.getConflictCount());
            responseEnvelope.setOverwriteCount(versionedKeyValueStore.getOverwriteCount());
            return responseEnvelope;
        }

        return Envelope.dumpResponse(requestEnvelope.getRequestId(), keyValueStore.snapshot());
    }
}
