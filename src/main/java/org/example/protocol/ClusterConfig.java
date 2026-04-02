package org.example.protocol;

import org.example.protocol.ProtocolConstants.ClusterMode;
import org.example.protocol.ProtocolConstants.ReplicationMode;
import org.example.protocol.ProtocolConstants.Topology;

import java.util.Set;

public record ClusterConfig(
        ReplicationMode replicationMode,
        int replicationFactor,
        Integer semiSyncAcks,
        int replicationDelayMinMs,
        int replicationDelayMaxMs,
        ClusterMode mode,
        Topology topology,
        String starCenterId,
        Set<String> leaderNodeIds
) {
    public static ClusterConfig defaults() {
        return new ClusterConfig(
                ReplicationMode.ASYNC, 1, null, 0, 0,
                ClusterMode.SINGLE, Topology.MESH, null, Set.of()
        );
    }

    public ClusterConfig withMode(ClusterMode newMode) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, newMode, topology, starCenterId, leaderNodeIds);
    }

    public ClusterConfig withTopology(Topology newTopology) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, newTopology, starCenterId, leaderNodeIds);
    }

    public ClusterConfig withStarCenter(String newStarCenterId) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, newStarCenterId, leaderNodeIds);
    }

    public ClusterConfig withLeaderNodeIds(Set<String> newLeaderNodeIds) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, newLeaderNodeIds);
    }

    public ClusterConfig withDelays(int min, int max) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                min, max, mode, topology, starCenterId, leaderNodeIds);
    }

    public ClusterConfig withReplicationMode(ReplicationMode rm) {
        return new ClusterConfig(rm, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds);
    }

    public ClusterConfig withReplicationFactor(int rf) {
        return new ClusterConfig(replicationMode, rf, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds);
    }

    public ClusterConfig withSemiSyncAcks(Integer k) {
        return new ClusterConfig(replicationMode, replicationFactor, k,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds);
    }
}
