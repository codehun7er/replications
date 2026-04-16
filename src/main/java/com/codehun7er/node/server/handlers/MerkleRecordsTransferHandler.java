package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MerkleRecordEntry;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.leaderless.merkle.MerkleTree;
import com.codehun7er.node.leaderless.merkle.MerkleTreeBuilder;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class MerkleRecordsTransferHandler implements NodeMessageHandler {
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final NodeRuntimeState nodeRuntimeState;

    public MerkleRecordsTransferHandler(VersionedKeyValueStore versionedKeyValueStore, NodeRuntimeState nodeRuntimeState) {
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.nodeRuntimeState = nodeRuntimeState;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        Integer bucketIndex = requestEnvelope.getMerkleBucketIndex();
        if (bucketIndex == null || bucketIndex < 0 || bucketIndex >= MerkleTree.BUCKET_COUNT) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "MERKLE_RECORDS_TRANSFER requires a valid bucketIndex");
        }

        List<MerkleRecordEntry> bucketRecords = new ArrayList<>();
        Map<String, VersionedValue> snapshot = versionedKeyValueStore.snapshot();
        for (Map.Entry<String, VersionedValue> entry : snapshot.entrySet()) {
            if (MerkleTreeBuilder.bucketIndexFor(entry.getKey()) != bucketIndex) {
                continue;
            }
            VersionedValue versionedValue = entry.getValue();
            bucketRecords.add(new MerkleRecordEntry(
                    entry.getKey(),
                    versionedValue.value(),
                    new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()),
                    versionedValue.operationId()));
        }

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setType(MessageType.MERKLE_RECORDS_ACK);
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setMerkleBucketIndex(bucketIndex);
        responseEnvelope.setMerkleBucketRecords(bucketRecords);
        return responseEnvelope;
    }
}
