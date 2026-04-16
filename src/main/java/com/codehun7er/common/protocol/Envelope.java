package com.codehun7er.common.protocol;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class Envelope {
    private String requestId;
    private String clientId;
    private MessageType type;
    private String operationId;
    private String originNodeId;
    private String operationType;
    private String key;
    private String value;
    private StatusCode status;
    private ErrorCode errorCode;
    private String errorMessage;
    private String leaderNodeId;
    private String sourceNodeId;
    private ClusterUpdatePayload clusterUpdatePayload;
    private Map<String, String> dumpData;
    private VersionInfo version;
    private Map<String, VersionInfo> dumpVersions;
    private Long conflictCount;
    private Long overwriteCount;

    private String intendedHomeNodeId;
    private String targetNodeId;
    private List<HintSnapshotEntry> hintSnapshot;
    private String merkleRootHash;
    private List<String> merkleLeafHashes;
    private Integer merkleBucketIndex;
    private List<MerkleRecordEntry> merkleBucketRecords;
    private Integer antiEntropyRecoveredKeys;
    private Integer hintsDelivered;
    private Integer hintsFailed;
    private Map<String, Long> metrics;
    private String payloadOperationId;

    public static Envelope okResponse(String requestId) {
        Envelope envelope = new Envelope();
        envelope.setRequestId(requestId);
        envelope.setStatus(StatusCode.OK);
        return envelope;
    }

    public static Envelope errorResponse(String requestId, ErrorCode errorCode, String errorMessage) {
        Envelope envelope = new Envelope();
        envelope.setRequestId(requestId);
        envelope.setStatus(StatusCode.ERROR);
        envelope.setErrorCode(errorCode);
        envelope.setErrorMessage(errorMessage);
        return envelope;
    }

    public static Envelope dumpResponse(String requestId, Map<String, String> dataByKey) {
        Envelope envelope = okResponse(requestId);
        envelope.setDumpData(new LinkedHashMap<>(dataByKey));
        return envelope;
    }

    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public String getClientId() {
        return clientId;
    }

    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    public MessageType getType() {
        return type;
    }

    public void setType(MessageType type) {
        this.type = type;
    }

    public String getOperationId() {
        return operationId;
    }

    public void setOperationId(String operationId) {
        this.operationId = operationId;
    }

    public String getOriginNodeId() {
        return originNodeId;
    }

    public void setOriginNodeId(String originNodeId) {
        this.originNodeId = originNodeId;
    }

    public String getOperationType() {
        return operationType;
    }

    public void setOperationType(String operationType) {
        this.operationType = operationType;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public String getValue() {
        return value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    public StatusCode getStatus() {
        return status;
    }

    public void setStatus(StatusCode status) {
        this.status = status;
    }

    public ErrorCode getErrorCode() {
        return errorCode;
    }

    public void setErrorCode(ErrorCode errorCode) {
        this.errorCode = errorCode;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public String getLeaderNodeId() {
        return leaderNodeId;
    }

    public void setLeaderNodeId(String leaderNodeId) {
        this.leaderNodeId = leaderNodeId;
    }

    public String getSourceNodeId() {
        return sourceNodeId;
    }

    public void setSourceNodeId(String sourceNodeId) {
        this.sourceNodeId = sourceNodeId;
    }

    public ClusterUpdatePayload getClusterUpdatePayload() {
        return clusterUpdatePayload;
    }

    public void setClusterUpdatePayload(ClusterUpdatePayload clusterUpdatePayload) {
        this.clusterUpdatePayload = clusterUpdatePayload;
    }

    public Map<String, String> getDumpData() {
        return dumpData;
    }

    public void setDumpData(Map<String, String> dumpData) {
        this.dumpData = dumpData;
    }

    public VersionInfo getVersion() {
        return version;
    }

    public void setVersion(VersionInfo version) {
        this.version = version;
    }

    public Map<String, VersionInfo> getDumpVersions() {
        return dumpVersions;
    }

    public void setDumpVersions(Map<String, VersionInfo> dumpVersions) {
        this.dumpVersions = dumpVersions;
    }

    public Long getConflictCount() {
        return conflictCount;
    }

    public void setConflictCount(Long conflictCount) {
        this.conflictCount = conflictCount;
    }

    public Long getOverwriteCount() {
        return overwriteCount;
    }

    public void setOverwriteCount(Long overwriteCount) {
        this.overwriteCount = overwriteCount;
    }

    public String getIntendedHomeNodeId() {
        return intendedHomeNodeId;
    }

    public void setIntendedHomeNodeId(String intendedHomeNodeId) {
        this.intendedHomeNodeId = intendedHomeNodeId;
    }

    public String getTargetNodeId() {
        return targetNodeId;
    }

    public void setTargetNodeId(String targetNodeId) {
        this.targetNodeId = targetNodeId;
    }

    public List<HintSnapshotEntry> getHintSnapshot() {
        return hintSnapshot;
    }

    public void setHintSnapshot(List<HintSnapshotEntry> hintSnapshot) {
        this.hintSnapshot = hintSnapshot;
    }

    public String getMerkleRootHash() {
        return merkleRootHash;
    }

    public void setMerkleRootHash(String merkleRootHash) {
        this.merkleRootHash = merkleRootHash;
    }

    public List<String> getMerkleLeafHashes() {
        return merkleLeafHashes;
    }

    public void setMerkleLeafHashes(List<String> merkleLeafHashes) {
        this.merkleLeafHashes = merkleLeafHashes;
    }

    public Integer getMerkleBucketIndex() {
        return merkleBucketIndex;
    }

    public void setMerkleBucketIndex(Integer merkleBucketIndex) {
        this.merkleBucketIndex = merkleBucketIndex;
    }

    public List<MerkleRecordEntry> getMerkleBucketRecords() {
        return merkleBucketRecords;
    }

    public void setMerkleBucketRecords(List<MerkleRecordEntry> merkleBucketRecords) {
        this.merkleBucketRecords = merkleBucketRecords;
    }

    public Integer getAntiEntropyRecoveredKeys() {
        return antiEntropyRecoveredKeys;
    }

    public void setAntiEntropyRecoveredKeys(Integer antiEntropyRecoveredKeys) {
        this.antiEntropyRecoveredKeys = antiEntropyRecoveredKeys;
    }

    public Integer getHintsDelivered() {
        return hintsDelivered;
    }

    public void setHintsDelivered(Integer hintsDelivered) {
        this.hintsDelivered = hintsDelivered;
    }

    public Integer getHintsFailed() {
        return hintsFailed;
    }

    public void setHintsFailed(Integer hintsFailed) {
        this.hintsFailed = hintsFailed;
    }

    public Map<String, Long> getMetrics() {
        return metrics;
    }

    public void setMetrics(Map<String, Long> metrics) {
        this.metrics = metrics;
    }

    public String getPayloadOperationId() {
        return payloadOperationId;
    }

    public void setPayloadOperationId(String payloadOperationId) {
        this.payloadOperationId = payloadOperationId;
    }
}
