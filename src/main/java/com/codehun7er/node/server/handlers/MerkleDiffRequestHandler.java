package com.codehun7er.node.server.handlers;

import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.node.leaderless.merkle.MerkleTree;
import com.codehun7er.node.leaderless.merkle.MerkleTreeBuilder;
import com.codehun7er.node.server.NodeMessageHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.VersionedKeyValueStore;

public class MerkleDiffRequestHandler implements NodeMessageHandler {
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final NodeRuntimeState nodeRuntimeState;

    public MerkleDiffRequestHandler(VersionedKeyValueStore versionedKeyValueStore, NodeRuntimeState nodeRuntimeState) {
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.nodeRuntimeState = nodeRuntimeState;
    }

    @Override
    public Envelope handle(Envelope requestEnvelope) {
        MerkleTree merkleTree = MerkleTreeBuilder.buildFromStore(versionedKeyValueStore);
        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setType(MessageType.MERKLE_DIFF_RESPONSE);
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        responseEnvelope.setMerkleRootHash(merkleTree.getRootHashHex());
        responseEnvelope.setMerkleLeafHashes(merkleTree.getLeafHashesHex());
        return responseEnvelope;
    }
}
