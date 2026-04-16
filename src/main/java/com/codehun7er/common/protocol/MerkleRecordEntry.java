package com.codehun7er.common.protocol;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class MerkleRecordEntry {
    private String key;
    private String value;
    private VersionInfo version;
    private String operationId;

    public MerkleRecordEntry() {
    }

    public MerkleRecordEntry(String key, String value, VersionInfo version, String operationId) {
        this.key = key;
        this.value = value;
        this.version = version;
        this.operationId = operationId;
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

    public VersionInfo getVersion() {
        return version;
    }

    public void setVersion(VersionInfo version) {
        this.version = version;
    }

    public String getOperationId() {
        return operationId;
    }

    public void setOperationId(String operationId) {
        this.operationId = operationId;
    }
}
