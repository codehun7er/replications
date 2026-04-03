package com.codehun7er.node.storage;

public record VersionedValue(String value, long lamport, String nodeId) {

    public boolean winsOver(VersionedValue other) {
        if (this.lamport != other.lamport) {
            return this.lamport > other.lamport;
        }
        return this.nodeId.compareTo(other.nodeId) > 0;
    }
}
