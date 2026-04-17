package org.example.integration;

import org.example.cli.CliNodeClient;
import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.node.NodeRequestHandler;
import org.example.node.network.JsonLineCodec;
import org.example.node.network.NodeTcpServer;
import org.example.node.storage.LamportClock;
import org.example.node.storage.VersionedKeyValueStore;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants;
import org.example.protocol.ProtocolConstants.*;
import org.example.protocol.model.ProtocolMessages;
import org.example.replication.DefaultReplicationCoordinator;
import org.example.replication.MultiLeaderReplicationCoordinator;
import org.junit.jupiter.api.*;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class MultiLeaderIntegrationTest {

    private static final int NODE_COUNT = 5;
    private final List<NodeContext> nodes = new ArrayList<>();
    private final CliNodeClient client = new CliNodeClient(new JsonLineCodec());
    private final ExecutorService serverPool = Executors.newCachedThreadPool();

    record NodeContext(
            String nodeId,
            int port,
            ClusterState clusterState,
            VersionedKeyValueStore store,
            NodeTcpServer server,
            DefaultReplicationCoordinator singleCoord,
            MultiLeaderReplicationCoordinator multiCoord
    ) {}

    @BeforeEach
    void setUp() throws Exception {
        for (int i = 1; i <= NODE_COUNT; i++) {
            String nodeId = "node-" + i;
            int port = findFreePort();
            ClusterState state = new ClusterState();
            VersionedKeyValueStore store = new VersionedKeyValueStore();
            JsonLineCodec codec = new JsonLineCodec();
            LamportClock clock = new LamportClock();

            DefaultReplicationCoordinator singleCoord = new DefaultReplicationCoordinator(nodeId, state, store, codec);
            MultiLeaderReplicationCoordinator multiCoord = new MultiLeaderReplicationCoordinator(nodeId, state, store, clock, codec);

            NodeRequestHandler handler = new NodeRequestHandler(nodeId, state, store, singleCoord);
            handler.setMultiLeaderCoordinator(multiCoord);
            handler.setVersionedStore(store);

            NodeTcpServer server = new NodeTcpServer("127.0.0.1", port, codec, handler);
            serverPool.submit(() -> {
                try { server.start(); } catch (Exception ignored) {}
            });

            nodes.add(new NodeContext(nodeId, port, state, store, server, singleCoord, multiCoord));
        }
        Thread.sleep(500); // let servers start

        // Build membership and config — MULTI mode, MESH topology, first 4 nodes are leaders
        broadcastConfig(ClusterMode.MULTI, Topology.MESH, null);
    }

    @AfterEach
    void tearDown() {
        for (NodeContext ctx : nodes) {
            ctx.server.stop();
            ctx.singleCoord.shutdown();
            ctx.multiCoord.shutdown();
        }
        serverPool.shutdownNow();
        nodes.clear();
    }

    // --------------- helper methods ---------------

    private void broadcastConfig(ClusterMode mode, Topology topology, String starCenter) throws IOException {
        Map<String, NodeEndpoint> members = new LinkedHashMap<>();
        for (NodeContext ctx : nodes) {
            members.put(ctx.nodeId, new NodeEndpoint(ctx.nodeId, "127.0.0.1", ctx.port));
        }
        // First 4 sorted nodes are leaders
        Set<String> leaders = new LinkedHashSet<>();
        List<String> sorted = new ArrayList<>(members.keySet());
        Collections.sort(sorted);
        for (int i = 0; i < Math.min(4, sorted.size()); i++) {
            leaders.add(sorted.get(i));
        }

        ClusterConfig config = new ClusterConfig(
                ReplicationMode.ASYNC, 1, null, 0, 0,
                mode, topology, starCenter, leaders,
                java.util.Set.of(), java.util.Set.of(), 3, 3,
                org.example.protocol.ProtocolConstants.WriteQuorumMode.STRICT
        );
        String leaderId = sorted.get(0);
        ProtocolMessages.ClusterUpdate update = new ProtocolMessages.ClusterUpdate(leaderId, members, config);

        for (NodeContext ctx : nodes) {
            NodeEndpoint ep = new NodeEndpoint(ctx.nodeId, "127.0.0.1", ctx.port);
            client.sendClusterUpdate(ep, UUID.randomUUID().toString(), update);
        }
    }

    private NodeEndpoint endpoint(NodeContext ctx) {
        return new NodeEndpoint(ctx.nodeId, "127.0.0.1", ctx.port);
    }

    private ProtocolMessages.NodeResponse put(NodeContext target, String key, String value) throws IOException {
        ProtocolMessages.ClientRequest req = ProtocolMessages.ClientRequest.put(UUID.randomUUID().toString(), "test", key, value);
        return client.sendClientRequest(endpoint(target), req);
    }

    private ProtocolMessages.NodeResponse get(NodeContext target, String key) throws IOException {
        ProtocolMessages.ClientRequest req = ProtocolMessages.ClientRequest.get(UUID.randomUUID().toString(), "test", key);
        return client.sendClientRequest(endpoint(target), req);
    }

    private ProtocolMessages.NodeResponse dump(NodeContext target) throws IOException {
        ProtocolMessages.ClientRequest req = ProtocolMessages.ClientRequest.dump(UUID.randomUUID().toString(), "test");
        return client.sendClientRequest(endpoint(target), req);
    }

    private NodeContext nodeByName(String name) {
        return nodes.stream().filter(n -> n.nodeId.equals(name)).findFirst().orElseThrow();
    }

    private static int findFreePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    // --------------- tests ---------------

    @Test
    void testFollowerRejectsPut() throws Exception {
        // node-5 is a follower (only node-1..4 are leaders)
        NodeContext follower = nodeByName("node-5");
        ProtocolMessages.NodeResponse resp = put(follower, "k1", "v1");

        assertEquals(ResponseStatus.ERROR, resp.status());
        assertEquals(ErrorCode.NOT_LEADER_FOR_WRITE, resp.errorCode());
        assertNotNull(resp.leaderNodeId(), "leaderNodeId hint should be set");
    }

    @Test
    void testLeaderAcceptsPut() throws Exception {
        NodeContext leader = nodeByName("node-1");
        ProtocolMessages.NodeResponse resp = put(leader, "k1", "v1");

        assertEquals(ResponseStatus.OK, resp.status());
    }

    @Test
    void testMeshReplication() throws Exception {
        NodeContext leader = nodeByName("node-1");
        ProtocolMessages.NodeResponse resp = put(leader, "mesh-key", "mesh-value");
        assertEquals(ResponseStatus.OK, resp.status());

        Thread.sleep(2000);

        for (NodeContext ctx : nodes) {
            ProtocolMessages.NodeResponse getResp = get(ctx, "mesh-key");
            assertEquals(ResponseStatus.OK, getResp.status(),
                    "GET on " + ctx.nodeId + " should succeed");
            assertEquals("mesh-value", getResp.value(),
                    "Value on " + ctx.nodeId + " should match after replication");
        }
    }

    @Test
    void testConflictResolutionLWW() throws Exception {
        NodeContext node1 = nodeByName("node-1");
        NodeContext node2 = nodeByName("node-2");

        // Write "x"="A" on node-1, then "x"="B" on node-2
        put(node1, "x", "A");
        put(node2, "x", "B");

        Thread.sleep(2000);

        // All nodes must converge to the same value
        String firstValue = get(nodes.get(0), "x").value();
        assertNotNull(firstValue, "Value for 'x' should exist");
        for (NodeContext ctx : nodes) {
            String v = get(ctx, "x").value();
            assertEquals(firstValue, v,
                    "All nodes must converge; " + ctx.nodeId + " has '" + v + "' but expected '" + firstValue + "'");
        }

        // The winner should be node-2's write ("B") because it has a higher lamport
        // (node-2 writes after node-1, so its lamport is >= node-1's).
        // If lamport ties, the higher nodeId wins: "node-2" > "node-1" lexicographically.
        assertEquals("B", firstValue,
                "LWW should resolve to the later write or higher nodeId on tie");
    }

    @Test
    void testRingReplication() throws Exception {
        broadcastConfig(ClusterMode.MULTI, Topology.RING, null);
        Thread.sleep(300);

        NodeContext leader = nodeByName("node-1");
        put(leader, "ring-key", "ring-value");

        Thread.sleep(3000);

        for (NodeContext ctx : nodes) {
            ProtocolMessages.NodeResponse getResp = get(ctx, "ring-key");
            assertEquals(ResponseStatus.OK, getResp.status());
            assertEquals("ring-value", getResp.value(),
                    "RING replication: value missing on " + ctx.nodeId);
        }
    }

    @Test
    void testStarReplication() throws Exception {
        broadcastConfig(ClusterMode.MULTI, Topology.STAR, "node-3");
        Thread.sleep(300);

        NodeContext leader = nodeByName("node-1");
        put(leader, "star-key", "star-value");

        Thread.sleep(2000);

        for (NodeContext ctx : nodes) {
            ProtocolMessages.NodeResponse getResp = get(ctx, "star-key");
            assertEquals(ResponseStatus.OK, getResp.status());
            assertEquals("star-value", getResp.value(),
                    "STAR replication: value missing on " + ctx.nodeId);
        }
    }

    @Test
    void testSingleModeCompatibility() throws Exception {
        // Switch to SINGLE mode — node-1 is the leader
        Map<String, NodeEndpoint> members = new LinkedHashMap<>();
        for (NodeContext ctx : nodes) {
            members.put(ctx.nodeId, new NodeEndpoint(ctx.nodeId, "127.0.0.1", ctx.port));
        }
        ClusterConfig config = new ClusterConfig(
                ReplicationMode.ASYNC, 1, null, 0, 0,
                ClusterMode.SINGLE, Topology.MESH, null, Set.of(),
                java.util.Set.of(), java.util.Set.of(), 3, 3,
                org.example.protocol.ProtocolConstants.WriteQuorumMode.STRICT
        );
        ProtocolMessages.ClusterUpdate update = new ProtocolMessages.ClusterUpdate("node-1", members, config);
        for (NodeContext ctx : nodes) {
            client.sendClusterUpdate(endpoint(ctx), UUID.randomUUID().toString(), update);
        }
        Thread.sleep(300);

        // PUT on node-1 (leader) should succeed
        ProtocolMessages.NodeResponse okResp = put(nodeByName("node-1"), "single-k", "single-v");
        assertEquals(ResponseStatus.OK, okResp.status());

        // PUT on node-2 (follower) should fail with NOT_LEADER
        ProtocolMessages.NodeResponse errResp = put(nodeByName("node-2"), "single-k2", "v2");
        assertEquals(ResponseStatus.ERROR, errResp.status());
        assertEquals(ErrorCode.NOT_LEADER, errResp.errorCode());
    }

    @Test
    void testGetReturnsVersionInfo() throws Exception {
        NodeContext leader = nodeByName("node-1");
        put(leader, "vk", "vv");

        ProtocolMessages.NodeResponse getResp = get(leader, "vk");
        assertEquals(ResponseStatus.OK, getResp.status());
        assertEquals("vv", getResp.value());

        // In MULTI mode, GET should include versionedPayload
        assertNotNull(getResp.versionedPayload(), "versionedPayload should be present in MULTI mode GET");
        assertTrue(getResp.versionedPayload().containsKey("vk"), "versionedPayload should contain the key");

        Map<String, Object> entry = getResp.versionedPayload().get("vk");
        assertNotNull(entry.get("lamport"), "lamport should be present in versioned entry");
        assertNotNull(entry.get("nodeId"), "nodeId should be present in versioned entry");
        assertEquals("vv", entry.get("value"), "versioned entry value should match");
    }

    @Test
    void testDumpReturnsVersionInfo() throws Exception {
        NodeContext leader = nodeByName("node-1");
        put(leader, "dk", "dv");

        ProtocolMessages.NodeResponse dumpResp = dump(leader);
        assertEquals(ResponseStatus.OK, dumpResp.status());

        // payload (plain map) should contain the key
        assertNotNull(dumpResp.payload(), "payload should be present in MULTI mode DUMP");
        assertEquals("dv", dumpResp.payload().get("dk"));

        // versionedPayload should also be present
        assertNotNull(dumpResp.versionedPayload(), "versionedPayload should be present in MULTI mode DUMP");
        assertTrue(dumpResp.versionedPayload().containsKey("dk"));

        Map<String, Object> entry = dumpResp.versionedPayload().get("dk");
        assertNotNull(entry.get("lamport"), "lamport should be in versioned dump entry");
        assertNotNull(entry.get("nodeId"), "nodeId should be in versioned dump entry");
        assertEquals("dv", entry.get("value"));
    }
}
