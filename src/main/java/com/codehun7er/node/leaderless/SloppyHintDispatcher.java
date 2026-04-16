package com.codehun7er.node.leaderless;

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
import java.util.Collections;
import java.util.List;
import java.util.UUID;

public class SloppyHintDispatcher {
    private final NodeRuntimeState nodeRuntimeState;
    private final TcpRequestClient tcpRequestClient;

    public SloppyHintDispatcher(NodeRuntimeState nodeRuntimeState, TcpRequestClient tcpRequestClient) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.tcpRequestClient = tcpRequestClient;
    }

    public int storeHintsOnSpareNodes(List<String> unreachableHomeNodeIds,
                                       List<String> spareNodeIds,
                                       String operationId,
                                       String key,
                                       VersionedValue versionedValue,
                                       int additionalAcksNeeded) {
        if (spareNodeIds.isEmpty() || unreachableHomeNodeIds.isEmpty() || additionalAcksNeeded <= 0) {
            return 0;
        }

        List<String> orderedSpareNodeIds = new ArrayList<>(spareNodeIds);
        Collections.sort(orderedSpareNodeIds);

        int successfulHintDeliveries = 0;
        int primarySpareIndex = 0;
        for (String unreachableHomeNodeId : unreachableHomeNodeIds) {
            if (successfulHintDeliveries >= additionalAcksNeeded) {
                break;
            }
            boolean delivered = false;
            for (int offset = 0; offset < orderedSpareNodeIds.size(); offset++) {
                String candidateSpareNodeId = orderedSpareNodeIds.get((primarySpareIndex + offset) % orderedSpareNodeIds.size());
                if (sendHintedHandoffTransfer(candidateSpareNodeId, unreachableHomeNodeId, operationId, key, versionedValue)) {
                    delivered = true;
                    break;
                }
            }
            if (delivered) {
                successfulHintDeliveries++;
            }
            primarySpareIndex++;
        }
        return successfulHintDeliveries;
    }

    private boolean sendHintedHandoffTransfer(String spareNodeId,
                                               String intendedHomeNodeId,
                                               String operationId,
                                               String key,
                                               VersionedValue versionedValue) {
        NodeEndpoint spareEndpoint = nodeRuntimeState.getNodeEndpoint(spareNodeId);
        if (spareEndpoint == null) {
            return false;
        }

        String perTargetEnvelopeOperationId = operationId + "::" + intendedHomeNodeId;
        Envelope hintEnvelope = new Envelope();
        hintEnvelope.setType(MessageType.HINTED_HANDOFF_TRANSFER);
        hintEnvelope.setRequestId(UUID.randomUUID().toString());
        hintEnvelope.setClientId(nodeRuntimeState.getLocalNodeId());
        hintEnvelope.setOperationId(perTargetEnvelopeOperationId);
        hintEnvelope.setPayloadOperationId(operationId);
        hintEnvelope.setOriginNodeId(nodeRuntimeState.getLocalNodeId());
        hintEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        hintEnvelope.setKey(key);
        hintEnvelope.setValue(versionedValue.value());
        hintEnvelope.setVersion(new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()));
        hintEnvelope.setIntendedHomeNodeId(intendedHomeNodeId);
        try {
            Envelope responseEnvelope = tcpRequestClient.sendRequest(spareEndpoint, hintEnvelope);
            return responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK;
        } catch (IOException ignored) {
            return false;
        }
    }
}
