package org.example.replication;

import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.node.storage.LamportClock;
import org.example.node.storage.VersionedKeyValueStore;
import org.example.node.storage.VersionedValue;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants.OperationType;
import org.example.protocol.model.ProtocolMessages;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

public class MultiLeaderReplicationCoordinator {
    private static final int CONNECT_TIMEOUT_MS = 300;
    private static final int READ_TIMEOUT_MS = 700;

    private final String nodeId;
    private final ClusterState clusterState;
    private final VersionedKeyValueStore versionedStore;
    private final LamportClock lamportClock;
    private final TopologyRouter topologyRouter;
    private final ReplicationRpcClient rpcClient;
    private final ExecutorService replicationExecutor;

    public MultiLeaderReplicationCoordinator(
            String nodeId,
            ClusterState clusterState,
            VersionedKeyValueStore versionedStore,
            LamportClock lamportClock,
            JsonLineCodec codec
    ) {
        this.nodeId = nodeId;
        this.clusterState = clusterState;
        this.versionedStore = versionedStore;
        this.lamportClock = lamportClock;
        this.topologyRouter = new TopologyRouter();
        this.rpcClient = new ReplicationRpcClient(codec, CONNECT_TIMEOUT_MS, READ_TIMEOUT_MS);
        this.replicationExecutor = Executors.newCachedThreadPool(
                r -> new Thread(r, "multi-repl-worker-" + nodeId)
        );
    }

    /**
     * Handle a local CLIENT_PUT on a leader node in multi mode.
     * Increments lamport, stores locally, replicates per topology.
     */
    public ProtocolMessages.NodeResponse handleClientPut(ProtocolMessages.ClientRequest request) {
        long lamport = lamportClock.tick();
        ProtocolMessages.Version version = new ProtocolMessages.Version(lamport, nodeId);
        VersionedValue vv = new VersionedValue(request.value(), lamport, nodeId);
        versionedStore.putVersioned(request.key(), vv);
        System.out.printf("[%s] LOCAL PUT key=%s value=%s version=(%d, %s)%n",
                nodeId, request.key(), request.value(), lamport, nodeId);

        String operationId = UUID.randomUUID().toString();
        ProtocolMessages.ReplicationEvent event = new ProtocolMessages.ReplicationEvent(
                operationId, nodeId, nodeId, OperationType.PUT,
                request.key(), request.value(), version
        );

        List<String> targets = topologyRouter.getReplicationTargets(clusterState, nodeId, null, true);
        replicateAsync(event, targets);

        return ProtocolMessages.NodeResponse.ok(request.requestId());
    }

    /**
     * Handle incoming REPL_PUT from another node.
     * Apply LWW, update lamport, forward per topology if needed.
     */
    public boolean handleReplicationEvent(ProtocolMessages.ReplicationEvent event) {
        if (event.version() == null) return false;

        // Update local lamport clock
        lamportClock.update(event.version().lamport());

        // Apply with LWW
        VersionedValue incoming = new VersionedValue(
                event.value(), event.version().lamport(), event.version().nodeId()
        );
        boolean applied = versionedStore.putIfNewer(event.key(), incoming);
        System.out.printf("[%s] REPL_PUT from=%s key=%s value=%s version=(%d, %s) %s%n",
                nodeId, event.sourceNodeId(), event.key(), event.value(),
                event.version().lamport(), event.version().nodeId(),
                applied ? "APPLIED" : "IGNORED (older version)");

        // Forward per topology
        List<String> targets = topologyRouter.getReplicationTargets(
                clusterState, nodeId, event.sourceNodeId(), false
        );

        if (!targets.isEmpty()) {
            System.out.printf("[%s] FORWARDING key=%s to=%s%n", nodeId, event.key(), targets);
            ProtocolMessages.ReplicationEvent forwarded = new ProtocolMessages.ReplicationEvent(
                    event.operationId(), event.originNodeId(), nodeId,
                    event.operationType(), event.key(), event.value(), event.version()
            );
            replicateAsync(forwarded, targets);
        }

        return true;
    }

    public void shutdown() {
        replicationExecutor.shutdownNow();
    }

    private void replicateAsync(ProtocolMessages.ReplicationEvent event, List<String> targetNodeIds) {
        if (targetNodeIds.isEmpty()) return;

        ClusterConfig config = clusterState.getClusterConfig();
        int delayMin = config != null ? config.replicationDelayMinMs() : 0;
        int delayMax = config != null ? config.replicationDelayMaxMs() : 0;

        for (String targetId : targetNodeIds) {
            replicationExecutor.submit(() -> {
                applyDelay(delayMin, delayMax);
                Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
                NodeEndpoint endpoint = members.get(targetId);
                if (endpoint == null) return;
                rpcClient.sendMultiLeaderReplicationPut(endpoint, event, nodeId);
            });
        }
    }

    private void applyDelay(int min, int max) {
        if (min <= 0 && max <= 0) return;
        if (max < min) return;
        int delay = min == max ? min : ThreadLocalRandom.current().nextInt(min, max + 1);
        if (delay <= 0) return;
        try { Thread.sleep(delay); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
