package org.example.protocol;

import org.example.protocol.ProtocolConstants.ReplicationMode;

public record ClusterConfig(
        ReplicationMode replicationMode,
        int replicationFactor,
        Integer semiSyncAcks,
        int replicationDelayMinMs,
        int replicationDelayMaxMs
) {
    public static ClusterConfig defaults() {
        return new ClusterConfig(ReplicationMode.ASYNC, 1, null, 0, 0);
    }
}
