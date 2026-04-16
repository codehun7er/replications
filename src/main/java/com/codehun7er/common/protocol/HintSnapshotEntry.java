package com.codehun7er.common.protocol;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class HintSnapshotEntry {
    private String operationId;
    private String key;
    private String value;
    private VersionInfo version;
    private String intendedHomeNodeId;

    public HintSnapshotEntry() {
    }

    public HintSnapshotEntry(String operationId, String key, String value, VersionInfo version, String intendedHomeNodeId) {
        this.operationId = operationId;
        this.key = key;
        this.value = value;
        this.version = version;
        this.intendedHomeNodeId = intendedHomeNodeId;
    }

    public String getOperationId() {
        return operationId;
    }

    public void setOperationId(String operationId) {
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

    public String getIntendedHomeNodeId() {
        return intendedHomeNodeId;
    }

    public void setIntendedHomeNodeId(String intendedHomeNodeId) {
        this.intendedHomeNodeId = intendedHomeNodeId;
    }
}
