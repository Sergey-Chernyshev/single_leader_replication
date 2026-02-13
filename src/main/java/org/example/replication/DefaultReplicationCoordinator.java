package org.example.replication;

import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.node.storage.KeyValueStore;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants.ErrorCode;
import org.example.protocol.ProtocolConstants.OperationType;
import org.example.protocol.ProtocolConstants.ReplicationMode;
import org.example.protocol.model.ProtocolMessages;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class DefaultReplicationCoordinator implements ReplicationCoordinator {
    private static final long HOT_PATH_TIMEOUT_MS = 10_500L;
    private static final long RETRY_INTERVAL_MS = 300L;
    private static final int CONNECT_TIMEOUT_MS = 300;
    private static final int READ_TIMEOUT_MS = 700;

    private final String nodeId;
    private final ClusterState clusterState;
    private final KeyValueStore keyValueStore;
    private final ReplicationRpcClient rpcClient;
    private final ConcurrentMap<String, PendingReplication> pendingOperations =
            new ConcurrentHashMap<String, PendingReplication>();

    private final ScheduledExecutorService retryScheduler;
    private final ExecutorService replicationExecutor;

    public  DefaultReplicationCoordinator(
            String nodeId,
            ClusterState clusterState,
            KeyValueStore keyValueStore,
            JsonLineCodec codec
    ) {
        this.nodeId = nodeId;
        this.clusterState = clusterState;
        this.keyValueStore = keyValueStore;
        this.rpcClient = new ReplicationRpcClient(codec, CONNECT_TIMEOUT_MS, READ_TIMEOUT_MS);
        this.retryScheduler = Executors.newSingleThreadScheduledExecutor(
                r -> new Thread(r, "replication-retry-" + nodeId)
        );
        this.replicationExecutor = Executors.newCachedThreadPool(
                r -> new Thread(r, "replication-worker-" + nodeId)
        );
        retryScheduler.scheduleWithFixedDelay(
                this::dispatchPendingReplications,
                RETRY_INTERVAL_MS,
                RETRY_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
    }

    @Override
    public ProtocolMessages.NodeResponse handleClientPut(
            ProtocolMessages.ClientRequest request,
            ClusterState ignoredClusterState
    ) {
        keyValueStore.put(request.key(), request.value());

        String operationId = UUID.randomUUID().toString();
        ProtocolMessages.ReplicationEvent event = new ProtocolMessages.ReplicationEvent(
                operationId,
                nodeId,
                OperationType.PUT,
                request.key(),
                request.value()
        );

        Map<String, NodeEndpoint> followers = followersSnapshot();
        PendingReplication pendingReplication = new PendingReplication(event, followers.keySet());
        if (!pendingReplication.hasPendingFollowers()) {
            return ProtocolMessages.NodeResponse.ok(request.requestId());
        }

        pendingOperations.put(operationId, pendingReplication);

        ClusterConfig clusterConfig = safeClusterConfig();
        ReplicationMode mode = clusterConfig.replicationMode() == null
                ? ReplicationMode.ASYNC
                : clusterConfig.replicationMode();

        if (mode == ReplicationMode.ASYNC) {
            if (pendingReplication.tryStartDispatch()) {
                submitReplicationAttempt(pendingReplication);
            }
            return ProtocolMessages.NodeResponse.ok(request.requestId());
        }

        attemptReplicationOnce(pendingReplication);
        cleanupIfCompleted(pendingReplication);

        int requiredAcks = mode == ReplicationMode.SYNC
                ? Math.max(0, clusterConfig.replicationFactor() - 1)
                : resolveSemiSyncRequiredAcks(clusterConfig);
        if (requiredAcks <= 0) {
            return ProtocolMessages.NodeResponse.ok(request.requestId());
        }

        boolean acksReached = pendingReplication.awaitAcks(requiredAcks, HOT_PATH_TIMEOUT_MS);
        if (acksReached) {
            return ProtocolMessages.NodeResponse.ok(request.requestId());
        }

        return ProtocolMessages.NodeResponse.error(
                request.requestId(),
                ErrorCode.NOT_ENOUGH_REPLICAS,
                "Not enough replica acknowledgements in hot path"
        );
    }

    @Override
    public void handleReplicationAck(ProtocolMessages.ReplicationAck ack) {
        if (ack == null || ack.operationId() == null || ack.fromNodeId() == null) {
            return;
        }

        PendingReplication pending = pendingOperations.get(ack.operationId());
        if (pending == null) {
            return;
        }
        pending.markAcked(ack.fromNodeId());
        cleanupIfCompleted(pending);
    }

    @Override
    public void handleClusterUpdate(ProtocolMessages.ClusterUpdate update) {
        if (update == null || update.members() == null) {
            return;
        }

        Set<String> activeNodeIds = update.members().keySet();
        for (PendingReplication pending : pendingOperations.values()) {
            for (String followerId : pending.pendingFollowerSnapshot()) {
                if (!activeNodeIds.contains(followerId)) {
                    pending.markNoLongerRequired(followerId);
                }
            }
            cleanupIfCompleted(pending);
        }
    }

    @Override
    public void shutdown() {
        retryScheduler.shutdownNow();
        replicationExecutor.shutdownNow();
    }

    private int resolveSemiSyncRequiredAcks(ClusterConfig clusterConfig) {
        Integer k = clusterConfig.semiSyncAcks();
        if (k == null) {
            return Math.max(0, clusterConfig.replicationFactor() - 1);
        }
        return k;
    }

    private ClusterConfig safeClusterConfig() {
        ClusterConfig config = clusterState.getClusterConfig();
        return config == null ? ClusterConfig.defaults() : config;
    }

    private Map<String, NodeEndpoint> followersSnapshot() {
        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
        Map<String, NodeEndpoint> followers = new java.util.HashMap<String, NodeEndpoint>();
        for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
            if (!nodeId.equals(entry.getKey())) {
                followers.put(entry.getKey(), entry.getValue());
            }
        }
        return followers;
    }

    private void dispatchPendingReplications() {
        for (PendingReplication pending : pendingOperations.values()) {
            if (!pending.hasPendingFollowers()) {
                cleanupIfCompleted(pending);
                continue;
            }
            if (!pending.tryStartDispatch()) {
                continue;
            }
            submitReplicationAttempt(pending);
        }
    }

    private void attemptReplicationOnce(PendingReplication pending) {
        for (String followerId : pending.pendingFollowerSnapshot()) {
            NodeEndpoint endpoint = clusterState.getMembersSnapshot().get(followerId);
            if (endpoint == null || nodeId.equals(followerId)) {
                pending.markNoLongerRequired(followerId);
                continue;
            }

            boolean acked = rpcClient.sendReplicationPut(endpoint, pending.event());
            if (acked) {
                pending.markAcked(followerId);
            }
        }
    }

    private void cleanupIfCompleted(PendingReplication pending) {
        if (!pending.hasPendingFollowers()) {
            pendingOperations.remove(pending.event().operationId(), pending);
        }
    }

    private void submitReplicationAttempt(PendingReplication pending) {
        replicationExecutor.submit(() -> {
            try {
                attemptReplicationOnce(pending);
            } finally {
                pending.finishDispatch();
                cleanupIfCompleted(pending);
            }
        });
    }

    private static final class PendingReplication {
        private final ProtocolMessages.ReplicationEvent event;
        private final Set<String> pendingFollowers = ConcurrentHashMap.newKeySet();
        private final Set<String> ackedFollowers = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean dispatchInProgress = new AtomicBoolean(false);
        private final Object monitor = new Object();

        private PendingReplication(ProtocolMessages.ReplicationEvent event, Set<String> followerIds) {
            this.event = event;
            this.pendingFollowers.addAll(followerIds);
        }

        private ProtocolMessages.ReplicationEvent event() {
            return event;
        }

        private boolean hasPendingFollowers() {
            return !pendingFollowers.isEmpty();
        }

        private Set<String> pendingFollowerSnapshot() {
            return new HashSet<String>(pendingFollowers);
        }

        private boolean tryStartDispatch() {
            return dispatchInProgress.compareAndSet(false, true);
        }

        private void finishDispatch() {
            dispatchInProgress.set(false);
        }

        private void markAcked(String followerId) {
            boolean changed = pendingFollowers.remove(followerId);
            if (changed) {
                ackedFollowers.add(followerId);
                synchronized (monitor) {
                    monitor.notifyAll();
                }
            }
        }

        private void markNoLongerRequired(String followerId) {
            boolean changed = pendingFollowers.remove(followerId);
            if (changed) {
                synchronized (monitor) {
                    monitor.notifyAll();
                }
            }
        }

        private boolean awaitAcks(int requiredAcks, long timeoutMs) {
            long deadline = System.currentTimeMillis() + timeoutMs;
            synchronized (monitor) {
                while (ackedFollowers.size() < requiredAcks) {
                    long remaining = deadline - System.currentTimeMillis();
                    if (remaining <= 0) {
                        return false;
                    }
                    try {
                        monitor.wait(remaining);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
                return true;
            }
        }
    }
}
