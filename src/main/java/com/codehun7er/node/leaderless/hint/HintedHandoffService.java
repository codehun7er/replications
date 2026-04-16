package com.codehun7er.node.leaderless.hint;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.VersionedValue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class HintedHandoffService {
    private final NodeRuntimeState nodeRuntimeState;
    private final HintStore hintStore;
    private final TcpRequestClient tcpRequestClient;

    public HintedHandoffService(NodeRuntimeState nodeRuntimeState, HintStore hintStore) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.hintStore = hintStore;
        this.tcpRequestClient = new TcpRequestClient(2000);
    }

    public HandoffResult runForAllHomeReplicas() {
        int deliveredCount = 0;
        int failedCount = 0;
        List<String> intendedHomeNodeIds = new ArrayList<>(hintStore.snapshot().keySet());
        for (String intendedHomeNodeId : intendedHomeNodeIds) {
            HandoffResult singleTargetResult = runForTarget(intendedHomeNodeId);
            deliveredCount += singleTargetResult.deliveredCount();
            failedCount += singleTargetResult.failedCount();
        }
        return new HandoffResult(deliveredCount, failedCount);
    }

    public HandoffResult runForTarget(String intendedHomeNodeId) {
        List<HintRecord> drainedHints = hintStore.drainForHomeReplica(intendedHomeNodeId);
        if (drainedHints.isEmpty()) {
            return new HandoffResult(0, 0);
        }

        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(intendedHomeNodeId);
        if (targetEndpoint == null) {

            for (HintRecord undeliveredHint : drainedHints) {
                hintStore.store(undeliveredHint);
            }
            return new HandoffResult(0, drainedHints.size());
        }

        int deliveredCount = 0;
        int failedCount = 0;
        for (HintRecord hintRecord : drainedHints) {
            if (tryDeliverHint(hintRecord, targetEndpoint)) {
                deliveredCount++;
                nodeRuntimeState.incrementHintsDeliveredCount(1);
            } else {
                hintStore.store(hintRecord);
                failedCount++;
            }
        }
        return new HandoffResult(deliveredCount, failedCount);
    }

    private boolean tryDeliverHint(HintRecord hintRecord, NodeEndpoint targetEndpoint) {
        VersionedValue versionedValue = hintRecord.versionedValue();
        Envelope replicationEnvelope = new Envelope();
        replicationEnvelope.setType(MessageType.REPL_WRITE);
        replicationEnvelope.setRequestId(UUID.randomUUID().toString());
        replicationEnvelope.setClientId(nodeRuntimeState.getLocalNodeId());
        replicationEnvelope.setOperationId(hintRecord.operationId());
        replicationEnvelope.setOriginNodeId(versionedValue.nodeId());
        replicationEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        replicationEnvelope.setKey(hintRecord.key());
        replicationEnvelope.setValue(versionedValue.value());
        replicationEnvelope.setVersion(new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()));
        try {
            Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, replicationEnvelope);
            return responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK;
        } catch (IOException ignored) {
            return false;
        }
    }

    public record HandoffResult(int deliveredCount, int failedCount) {
    }
}
