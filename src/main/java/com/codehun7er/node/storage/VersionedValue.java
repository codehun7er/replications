package com.codehun7er.node.storage;

public record VersionedValue(String value, long lamport, String nodeId, String operationId) {

    public VersionedValue(String value, long lamport, String nodeId) {
        this(value, lamport, nodeId, "");
    }

    public boolean winsOver(VersionedValue other) {
        if (this.lamport != other.lamport) {
            return this.lamport > other.lamport;
        }
        return this.nodeId.compareTo(other.nodeId) > 0;
    }
}
