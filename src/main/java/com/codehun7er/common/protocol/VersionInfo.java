package com.codehun7er.common.protocol;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class VersionInfo implements Comparable<VersionInfo> {
    private long lamport;
    private String nodeId;

    public VersionInfo() {
    }

    public VersionInfo(long lamport, String nodeId) {
        this.lamport = lamport;
        this.nodeId = nodeId;
    }

    public long getLamport() {
        return lamport;
    }

    public void setLamport(long lamport) {
        this.lamport = lamport;
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    @Override
    public int compareTo(VersionInfo other) {
        if (this.lamport != other.lamport) {
            return Long.compare(this.lamport, other.lamport);
        }
        return this.nodeId.compareTo(other.nodeId);
    }

    @Override
    public String toString() {
        return "(lamport=" + lamport + ", nodeId=" + nodeId + ")";
    }
}
