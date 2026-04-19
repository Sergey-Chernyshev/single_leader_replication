package org.example.protocol;

import org.example.protocol.ProtocolConstants.ClusterMode;
import org.example.protocol.ProtocolConstants.ReplicationMode;
import org.example.protocol.ProtocolConstants.Topology;
import org.example.protocol.ProtocolConstants.WriteQuorumMode;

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
        Set<String> leaderNodeIds,
        Set<String> homeReplicaIds,
        Set<String> spareNodeIds,
        int writeQuorum,
        int readQuorum,
        WriteQuorumMode writeQuorumMode
) {
    public static ClusterConfig defaults() {
        return new ClusterConfig(
                ReplicationMode.ASYNC, 1, null, 0, 0,
                ClusterMode.SINGLE, Topology.MESH, null, Set.of(),
                Set.of(), Set.of(), 3, 3, WriteQuorumMode.STRICT
        );
    }

    public ClusterConfig withMode(ClusterMode newMode) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, newMode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withTopology(Topology newTopology) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, newTopology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withStarCenter(String newStarCenterId) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, newStarCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withLeaderNodeIds(Set<String> newLeaderNodeIds) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, newLeaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withDelays(int min, int max) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                min, max, mode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withReplicationMode(ReplicationMode rm) {
        return new ClusterConfig(rm, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withReplicationFactor(int rf) {
        return new ClusterConfig(replicationMode, rf, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withSemiSyncAcks(Integer k) {
        return new ClusterConfig(replicationMode, replicationFactor, k,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withHomeReplicas(Set<String> newHomeReplicaIds) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds,
                newHomeReplicaIds, spareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withSpareNodes(Set<String> newSpareNodeIds) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, newSpareNodeIds, writeQuorum, readQuorum, writeQuorumMode);
    }

    public ClusterConfig withQuorum(int w, int r) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, w, r, writeQuorumMode);
    }

    public ClusterConfig withWriteQuorumMode(WriteQuorumMode newMode) {
        return new ClusterConfig(replicationMode, replicationFactor, semiSyncAcks,
                replicationDelayMinMs, replicationDelayMaxMs, mode, topology, starCenterId, leaderNodeIds,
                homeReplicaIds, spareNodeIds, writeQuorum, readQuorum, newMode);
    }
}
