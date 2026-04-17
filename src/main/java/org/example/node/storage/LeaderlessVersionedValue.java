package org.example.node.storage;

public record LeaderlessVersionedValue(
        String value,
        long lamport,
        String nodeId,
        String operationId
) {
    public boolean isNewerThan(LeaderlessVersionedValue other) {
        if (other == null) return true;
        if (this.lamport != other.lamport) return this.lamport > other.lamport;
        return this.nodeId.compareTo(other.nodeId) > 0;
    }
}
