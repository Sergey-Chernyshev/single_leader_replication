package org.example.protocol;

import org.example.protocol.ProtocolConstants.ClusterMode;
import org.example.protocol.ProtocolConstants.Topology;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ClusterConfigTest {

    @Test
    void defaultsReturnsSingleModeAndMeshTopology() {
        ClusterConfig config = ClusterConfig.defaults();
        assertEquals(ClusterMode.SINGLE, config.mode());
        assertEquals(Topology.MESH, config.topology());
    }

    @Test
    void withModePreservesOtherFields() {
        ClusterConfig base = ClusterConfig.defaults()
                .withTopology(Topology.RING)
                .withStarCenter("center1")
                .withDelays(10, 50);

        ClusterConfig changed = base.withMode(ClusterMode.MULTI);

        assertEquals(ClusterMode.MULTI, changed.mode());
        assertEquals(Topology.RING, changed.topology());
        assertEquals("center1", changed.starCenterId());
        assertEquals(10, changed.replicationDelayMinMs());
        assertEquals(50, changed.replicationDelayMaxMs());
    }

    @Test
    void withTopologyPreservesOtherFields() {
        ClusterConfig base = ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withStarCenter("center1");

        ClusterConfig changed = base.withTopology(Topology.STAR);

        assertEquals(ClusterMode.MULTI, changed.mode());
        assertEquals(Topology.STAR, changed.topology());
        assertEquals("center1", changed.starCenterId());
    }

    @Test
    void withStarCenterPreservesOtherFields() {
        ClusterConfig base = ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withTopology(Topology.STAR);

        ClusterConfig changed = base.withStarCenter("nodeX");

        assertEquals(ClusterMode.MULTI, changed.mode());
        assertEquals(Topology.STAR, changed.topology());
        assertEquals("nodeX", changed.starCenterId());
    }

    @Test
    void withLeaderNodeIdsPreservesOtherFields() {
        ClusterConfig base = ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withTopology(Topology.RING);

        ClusterConfig changed = base.withLeaderNodeIds(Set.of("L1", "L2"));

        assertEquals(ClusterMode.MULTI, changed.mode());
        assertEquals(Topology.RING, changed.topology());
        assertEquals(Set.of("L1", "L2"), changed.leaderNodeIds());
    }

    @Test
    void withDelaysPreservesOtherFields() {
        ClusterConfig base = ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withTopology(Topology.STAR)
                .withStarCenter("hub");

        ClusterConfig changed = base.withDelays(100, 500);

        assertEquals(ClusterMode.MULTI, changed.mode());
        assertEquals(Topology.STAR, changed.topology());
        assertEquals("hub", changed.starCenterId());
        assertEquals(100, changed.replicationDelayMinMs());
        assertEquals(500, changed.replicationDelayMaxMs());
    }
}
