package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.HintSnapshotEntry;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.leaderless.hint.HintRecord;
import com.codehun7er.node.leaderless.hint.HintStore;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class ClientDumpHintsHandler implements NodeMessageHandler {
    private final NodeRuntimeState nodeRuntimeState;
    private final HintStore hintStore;

    public ClientDumpHintsHandler(NodeRuntimeState nodeRuntimeState, HintStore hintStore) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.hintStore = hintStore;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        List<HintSnapshotEntry> flattenedHintSnapshotEntries = new ArrayList<>();
        Map<String, List<HintRecord>> hintRecordsByIntendedHomeNodeId = hintStore.snapshot();
        for (Map.Entry<String, List<HintRecord>> entry : hintRecordsByIntendedHomeNodeId.entrySet()) {
            for (HintRecord hintRecord : entry.getValue()) {
                flattenedHintSnapshotEntries.add(new HintSnapshotEntry(
                        hintRecord.operationId(),
                        hintRecord.key(),
                        hintRecord.versionedValue().value(),
                        new VersionInfo(hintRecord.versionedValue().lamport(), hintRecord.versionedValue().nodeId()),
                        hintRecord.intendedHomeNodeId()));
            }
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setHintSnapshot(flattenedHintSnapshotEntries);
        return responseEnvelope;
    }
}
