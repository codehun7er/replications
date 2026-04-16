package com.codehun7er.node.leaderless.merkle;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.MerkleRecordEntry;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.node.leaderless.LeaderlessConfig;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.VersionedValue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class ClusterAntiEntropyService {
    private final NodeRuntimeState nodeRuntimeState;
    private final TcpRequestClient tcpRequestClient;

    public ClusterAntiEntropyService(NodeRuntimeState nodeRuntimeState) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.tcpRequestClient = new TcpRequestClient(5000);
    }

    public AntiEntropyResult runClusterWidePass() {
        LeaderlessConfig leaderlessConfig = nodeRuntimeState.getLeaderlessConfigSnapshot();
        List<String> sortedHomeReplicaNodeIds = new ArrayList<>(leaderlessConfig.getHomeReplicaNodeIds());
        Collections.sort(sortedHomeReplicaNodeIds);

        Map<String, String> rootHashByHomeNodeId = fetchRootsForAllHomes(sortedHomeReplicaNodeIds);
        if (allRootsAgree(rootHashByHomeNodeId)) {
            nodeRuntimeState.incrementAntiEntropyRunCount(1);
            return new AntiEntropyResult(0);
        }

        Map<String, List<String>> leafHashesByHomeNodeId = fetchLeafHashesForAllHomes(sortedHomeReplicaNodeIds);

        int totalRecoveredKeys = 0;
        for (int pairIndex = 0; pairIndex + 1 < sortedHomeReplicaNodeIds.size(); pairIndex++) {
            String leftHomeNodeId = sortedHomeReplicaNodeIds.get(pairIndex);
            String rightHomeNodeId = sortedHomeReplicaNodeIds.get(pairIndex + 1);
            String leftRoot = rootHashByHomeNodeId.get(leftHomeNodeId);
            String rightRoot = rootHashByHomeNodeId.get(rightHomeNodeId);
            if (leftRoot == null || rightRoot == null || leftRoot.equals(rightRoot)) {
                continue;
            }
            List<String> leftLeafHashesHex = leafHashesByHomeNodeId.get(leftHomeNodeId);
            List<String> rightLeafHashesHex = leafHashesByHomeNodeId.get(rightHomeNodeId);
            totalRecoveredKeys += reconcilePair(leftHomeNodeId, rightHomeNodeId, leftLeafHashesHex, rightLeafHashesHex);
        }

        nodeRuntimeState.incrementAntiEntropyRunCount(1);
        nodeRuntimeState.incrementAntiEntropyRecoveredKeyCount(totalRecoveredKeys);
        return new AntiEntropyResult(totalRecoveredKeys);
    }

    private Map<String, String> fetchRootsForAllHomes(List<String> homeReplicaNodeIds) {
        Map<String, String> rootHashByHomeNodeId = new LinkedHashMap<>();
        for (String homeReplicaNodeId : homeReplicaNodeIds) {
            String rootHashHex = fetchRootHash(homeReplicaNodeId);
            if (rootHashHex != null) {
                rootHashByHomeNodeId.put(homeReplicaNodeId, rootHashHex);
            }
        }
        return rootHashByHomeNodeId;
    }

    private Map<String, List<String>> fetchLeafHashesForAllHomes(List<String> homeReplicaNodeIds) {
        Map<String, List<String>> leafHashesByHomeNodeId = new LinkedHashMap<>();
        for (String homeReplicaNodeId : homeReplicaNodeIds) {
            List<String> leafHashesHex = fetchLeafHashes(homeReplicaNodeId);
            if (leafHashesHex != null) {
                leafHashesByHomeNodeId.put(homeReplicaNodeId, leafHashesHex);
            }
        }
        return leafHashesByHomeNodeId;
    }

    private String fetchRootHash(String homeReplicaNodeId) {
        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(homeReplicaNodeId);
        if (targetEndpoint == null) {
            return null;
        }
        Envelope request = new Envelope();
        request.setType(MessageType.MERKLE_ROOT_REQUEST);
        request.setRequestId(UUID.randomUUID().toString());
        request.setClientId(nodeRuntimeState.getLocalNodeId());
        try {
            Envelope response = tcpRequestClient.sendRequest(targetEndpoint, request);
            if (response == null || response.getStatus() != StatusCode.OK) {
                return null;
            }
            return response.getMerkleRootHash();
        } catch (IOException ignored) {
            return null;
        }
    }

    private List<String> fetchLeafHashes(String homeReplicaNodeId) {
        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(homeReplicaNodeId);
        if (targetEndpoint == null) {
            return null;
        }
        Envelope request = new Envelope();
        request.setType(MessageType.MERKLE_DIFF_REQUEST);
        request.setRequestId(UUID.randomUUID().toString());
        request.setClientId(nodeRuntimeState.getLocalNodeId());
        try {
            Envelope response = tcpRequestClient.sendRequest(targetEndpoint, request);
            if (response == null || response.getStatus() != StatusCode.OK) {
                return null;
            }
            return response.getMerkleLeafHashes();
        } catch (IOException ignored) {
            return null;
        }
    }

    private boolean allRootsAgree(Map<String, String> rootHashByHomeNodeId) {
        if (rootHashByHomeNodeId.size() < 2) {
            return true;
        }
        String referenceRootHashHex = null;
        for (String rootHashHex : rootHashByHomeNodeId.values()) {
            if (referenceRootHashHex == null) {
                referenceRootHashHex = rootHashHex;
            } else if (!referenceRootHashHex.equals(rootHashHex)) {
                return false;
            }
        }
        return true;
    }

    private int reconcilePair(String leftHomeNodeId,
                               String rightHomeNodeId,
                               List<String> leftLeafHashesHex,
                               List<String> rightLeafHashesHex) {
        if (leftLeafHashesHex == null || rightLeafHashesHex == null) {
            return 0;
        }
        int recoveredKeys = 0;
        for (int bucketIndex = 0; bucketIndex < MerkleTree.BUCKET_COUNT; bucketIndex++) {
            if (leftLeafHashesHex.get(bucketIndex).equals(rightLeafHashesHex.get(bucketIndex))) {
                continue;
            }
            List<MerkleRecordEntry> leftBucketRecords = fetchBucketRecords(leftHomeNodeId, bucketIndex);
            List<MerkleRecordEntry> rightBucketRecords = fetchBucketRecords(rightHomeNodeId, bucketIndex);
            Map<String, VersionedValue> leftByKey = indexByKey(leftBucketRecords);
            Map<String, VersionedValue> rightByKey = indexByKey(rightBucketRecords);
            Map<String, VersionedValue> mergedRecordsByKey = mergeBucketRecords(leftBucketRecords, rightBucketRecords);
            recoveredKeys += pushRecordsToReplica(leftHomeNodeId, mergedRecordsByKey, leftByKey);
            recoveredKeys += pushRecordsToReplica(rightHomeNodeId, mergedRecordsByKey, rightByKey);
        }
        return recoveredKeys;
    }

    private Map<String, VersionedValue> indexByKey(List<MerkleRecordEntry> bucketRecords) {
        Map<String, VersionedValue> indexedByKey = new LinkedHashMap<>();
        for (MerkleRecordEntry bucketRecord : bucketRecords) {
            if (bucketRecord.getKey() == null || bucketRecord.getVersion() == null) {
                continue;
            }
            String payloadOperationId = bucketRecord.getOperationId() == null ? "" : bucketRecord.getOperationId();
            indexedByKey.put(bucketRecord.getKey(), new VersionedValue(
                    bucketRecord.getValue() == null ? "" : bucketRecord.getValue(),
                    bucketRecord.getVersion().getLamport(),
                    bucketRecord.getVersion().getNodeId(),
                    payloadOperationId));
        }
        return indexedByKey;
    }

    private List<MerkleRecordEntry> fetchBucketRecords(String homeReplicaNodeId, int bucketIndex) {
        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(homeReplicaNodeId);
        if (targetEndpoint == null) {
            return Collections.emptyList();
        }
        Envelope request = new Envelope();
        request.setType(MessageType.MERKLE_RECORDS_TRANSFER);
        request.setRequestId(UUID.randomUUID().toString());
        request.setClientId(nodeRuntimeState.getLocalNodeId());
        request.setMerkleBucketIndex(bucketIndex);
        try {
            Envelope response = tcpRequestClient.sendRequest(targetEndpoint, request);
            if (response == null || response.getStatus() != StatusCode.OK || response.getMerkleBucketRecords() == null) {
                return Collections.emptyList();
            }
            return response.getMerkleBucketRecords();
        } catch (IOException ignored) {
            return Collections.emptyList();
        }
    }

    private Map<String, VersionedValue> mergeBucketRecords(List<MerkleRecordEntry> leftBucketRecords,
                                                            List<MerkleRecordEntry> rightBucketRecords) {
        Map<String, VersionedValue> mergedRecordsByKey = new LinkedHashMap<>();
        mergeRecordsInto(mergedRecordsByKey, leftBucketRecords);
        mergeRecordsInto(mergedRecordsByKey, rightBucketRecords);
        return mergedRecordsByKey;
    }

    private void mergeRecordsInto(Map<String, VersionedValue> mergedRecordsByKey, List<MerkleRecordEntry> bucketRecords) {
        for (MerkleRecordEntry bucketRecord : bucketRecords) {
            if (bucketRecord.getKey() == null || bucketRecord.getVersion() == null) {
                continue;
            }
            String payloadOperationId = bucketRecord.getOperationId() == null ? "" : bucketRecord.getOperationId();
            VersionedValue candidateVersionedValue = new VersionedValue(
                    bucketRecord.getValue() == null ? "" : bucketRecord.getValue(),
                    bucketRecord.getVersion().getLamport(),
                    bucketRecord.getVersion().getNodeId(),
                    payloadOperationId);
            VersionedValue existingVersionedValue = mergedRecordsByKey.get(bucketRecord.getKey());
            if (existingVersionedValue == null || candidateVersionedValue.winsOver(existingVersionedValue)) {
                mergedRecordsByKey.put(bucketRecord.getKey(), candidateVersionedValue);
            }
        }
    }

    private int pushRecordsToReplica(String homeReplicaNodeId,
                                      Map<String, VersionedValue> mergedRecordsByKey,
                                      Map<String, VersionedValue> currentRecordsByKey) {
        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(homeReplicaNodeId);
        if (targetEndpoint == null) {
            return 0;
        }
        int appliedRecordCount = 0;
        for (Map.Entry<String, VersionedValue> entry : mergedRecordsByKey.entrySet()) {
            VersionedValue currentOnTarget = currentRecordsByKey.get(entry.getKey());
            VersionedValue winning = entry.getValue();
            if (currentOnTarget != null && !winning.winsOver(currentOnTarget)) {
                continue;
            }
            String payloadOperationId = winning.operationId() == null || winning.operationId().isBlank()
                    ? UUID.randomUUID().toString()
                    : winning.operationId();
            Envelope replicationEnvelope = new Envelope();
            replicationEnvelope.setType(MessageType.REPL_WRITE);
            replicationEnvelope.setRequestId(UUID.randomUUID().toString());
            replicationEnvelope.setClientId(nodeRuntimeState.getLocalNodeId());
            replicationEnvelope.setOperationId(payloadOperationId);
            replicationEnvelope.setOriginNodeId(winning.nodeId());
            replicationEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
            replicationEnvelope.setKey(entry.getKey());
            replicationEnvelope.setValue(winning.value());
            replicationEnvelope.setVersion(new VersionInfo(winning.lamport(), winning.nodeId()));
            try {
                Envelope response = tcpRequestClient.sendRequest(targetEndpoint, replicationEnvelope);
                if (response != null && response.getStatus() == StatusCode.OK) {
                    appliedRecordCount++;
                }
            } catch (IOException ignored) {
            }
        }
        return appliedRecordCount;
    }

    public record AntiEntropyResult(int recoveredKeys) {
    }
}
