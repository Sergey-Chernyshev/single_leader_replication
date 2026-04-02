package org.example.replication;

import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants.ClusterMode;
import org.example.protocol.ProtocolConstants.Topology;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TopologyRouterTest {

    private TopologyRouter router;

    @BeforeEach
    void setUp() {
        router = new TopologyRouter();
    }

    private ClusterState buildClusterState(String... nodeIds) {
        ClusterState state = new ClusterState();
        for (String id : nodeIds) {
            state.addNode(new NodeEndpoint(id, "127.0.0.1", 8000));
        }
        return state;
    }

    // ---- MESH tests ----

    @Test
    void meshOriginGetsAllOtherNodes() {
        ClusterState state = buildClusterState("A", "B", "C");
        state.setClusterConfig(ClusterConfig.defaults().withMode(ClusterMode.MULTI).withTopology(Topology.MESH));

        List<String> targets = router.getReplicationTargets(state, "A", null, true);
        assertEquals(2, targets.size());
        assertTrue(targets.contains("B"));
        assertTrue(targets.contains("C"));
    }

    @Test
    void meshNonOriginGetsEmptyList() {
        ClusterState state = buildClusterState("A", "B", "C");
        state.setClusterConfig(ClusterConfig.defaults().withMode(ClusterMode.MULTI).withTopology(Topology.MESH));

        List<String> targets = router.getReplicationTargets(state, "B", "A", false);
        assertTrue(targets.isEmpty());
    }

    // ---- RING tests ----

    @Test
    void ringSortedOrderNextNode() {
        ClusterState state = buildClusterState("A", "B", "C", "D", "E");
        state.setClusterConfig(ClusterConfig.defaults().withMode(ClusterMode.MULTI).withTopology(Topology.RING));

        assertEquals(List.of("B"), router.getReplicationTargets(state, "A", null, true));
        assertEquals(List.of("C"), router.getReplicationTargets(state, "B", null, true));
        assertEquals(List.of("D"), router.getReplicationTargets(state, "C", null, true));
        assertEquals(List.of("E"), router.getReplicationTargets(state, "D", null, true));
        assertEquals(List.of("A"), router.getReplicationTargets(state, "E", null, true));
    }

    @Test
    void ringSingleNodeReturnsEmptyList() {
        ClusterState state = buildClusterState("A");
        state.setClusterConfig(ClusterConfig.defaults().withMode(ClusterMode.MULTI).withTopology(Topology.RING));

        List<String> targets = router.getReplicationTargets(state, "A", null, true);
        assertTrue(targets.isEmpty());
    }

    @Test
    void ringAlwaysReturnsExactlyOneTarget() {
        ClusterState state = buildClusterState("X", "Y", "Z");
        state.setClusterConfig(ClusterConfig.defaults().withMode(ClusterMode.MULTI).withTopology(Topology.RING));

        assertEquals(1, router.getReplicationTargets(state, "X", null, true).size());
        assertEquals(1, router.getReplicationTargets(state, "Y", null, true).size());
        assertEquals(1, router.getReplicationTargets(state, "Z", null, true).size());
    }

    // ---- STAR tests ----

    @Test
    void starCenterGetsAllOthers() {
        ClusterState state = buildClusterState("A", "B", "C");
        state.setClusterConfig(ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withTopology(Topology.STAR)
                .withStarCenter("A"));

        List<String> targets = router.getReplicationTargets(state, "A", null, true);
        assertEquals(2, targets.size());
        assertTrue(targets.contains("B"));
        assertTrue(targets.contains("C"));
    }

    @Test
    void starNonCenterGetsOnlyCenter() {
        ClusterState state = buildClusterState("A", "B", "C");
        state.setClusterConfig(ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withTopology(Topology.STAR)
                .withStarCenter("A"));

        List<String> targets = router.getReplicationTargets(state, "B", null, true);
        assertEquals(1, targets.size());
        assertEquals("A", targets.get(0));
    }

    @Test
    void starNullCenterIdReturnsEmptyList() {
        ClusterState state = buildClusterState("A", "B");
        state.setClusterConfig(ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withTopology(Topology.STAR)
                .withStarCenter(null));

        List<String> targets = router.getReplicationTargets(state, "A", null, true);
        assertTrue(targets.isEmpty());
    }

    @Test
    void starCenterNotInMembersReturnsEmptyForNonCenter() {
        ClusterState state = buildClusterState("A", "B");
        state.setClusterConfig(ClusterConfig.defaults()
                .withMode(ClusterMode.MULTI)
                .withTopology(Topology.STAR)
                .withStarCenter("Z"));

        List<String> targets = router.getReplicationTargets(state, "A", null, true);
        assertTrue(targets.isEmpty());
    }
}
