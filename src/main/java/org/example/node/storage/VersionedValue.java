package org.example.node.storage;

public record VersionedValue(String value, long lamport, String nodeId) {

    /**
     * LWW comparison: higher lamport wins; tie-break by nodeId (lexicographic).
     * Returns true if this version is newer than other.
     */
    public boolean isNewerThan(VersionedValue other) {
        if (other == null) return true;
        if (this.lamport != other.lamport) return this.lamport > other.lamport;
        return this.nodeId.compareTo(other.nodeId) > 0;
    }
}
