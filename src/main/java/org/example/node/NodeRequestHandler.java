package org.example.node;

import org.example.cluster.ClusterState;
import org.example.node.storage.KeyValueStore;
import org.example.protocol.ProtocolConstants.ErrorCode;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.OperationType;
import org.example.protocol.ProtocolValidator;
import org.example.protocol.ValidationError;
import org.example.protocol.model.ProtocolMessages;
import org.example.replication.ReplicationCoordinator;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

public class NodeRequestHandler {
    private static final long SEEN_OPERATION_TTL_MS = 5 * 60_000L;
    private static final int DEDUP_CLEANUP_EVERY_N_OPERATIONS = 128;

    private final String nodeId;
    private final ClusterState clusterState;
    private final KeyValueStore keyValueStore;
    private final ReplicationCoordinator replicationCoordinator;
    private final ConcurrentMap<String, Long> seenOperationExpirations =
            new ConcurrentHashMap<String, Long>();
    private final AtomicInteger dedupCleanupTicker = new AtomicInteger();

    public NodeRequestHandler(
            String nodeId,
            ClusterState clusterState,
            KeyValueStore keyValueStore,
            ReplicationCoordinator replicationCoordinator
    ) {
        this.nodeId = nodeId;
        this.clusterState = clusterState;
        this.keyValueStore = keyValueStore;
        this.replicationCoordinator = replicationCoordinator;
    }

    public ProtocolMessages.NodeResponse handleClientRequest(ProtocolMessages.ClientRequest request) {
        Optional<ValidationError> validationError = ProtocolValidator.validateClientRequest(request);
        if (validationError.isPresent()) {
            ValidationError error = validationError.get();
            return ProtocolMessages.NodeResponse.error(request.requestId(), error.errorCode(), error.message());
        }

        MessageType type = request.type();
        if (type == MessageType.CLIENT_PUT) {
            return handlePut(request);
        }
        if (type == MessageType.CLIENT_GET) {
            return ProtocolMessages.NodeResponse.okWithValue(request.requestId(), keyValueStore.get(request.key()));
        }
        if (type == MessageType.CLIENT_DUMP) {
            return ProtocolMessages.NodeResponse.okWithPayload(request.requestId(), keyValueStore.dump());
        }

        return ProtocolMessages.NodeResponse.error(
                request.requestId(),
                ErrorCode.BAD_REQUEST,
                "Unsupported client request type: " + type
        );
    }

    private ProtocolMessages.NodeResponse handlePut(ProtocolMessages.ClientRequest request) {
        if (!isLeaderNode()) {
            return ProtocolMessages.NodeResponse.notLeader(request.requestId(), clusterState.getLeaderNodeId());
        }

        return replicationCoordinator.handleClientPut(request, clusterState);
    }

    public ProtocolMessages.NodeResponse handleClusterUpdate(String requestId, ProtocolMessages.ClusterUpdate update) {
        Optional<ValidationError> validationError = ProtocolValidator.validateClusterUpdate(update);
        if (validationError.isPresent()) {
            ValidationError error = validationError.get();
            return ProtocolMessages.NodeResponse.error(requestId, error.errorCode(), error.message());
        }

        clusterState.applyClusterUpdate(update);
        replicationCoordinator.handleClusterUpdate(update);
        return ProtocolMessages.NodeResponse.ok(requestId);
    }

    public ProtocolMessages.NodeResponse handleReplicationEvent(
            String requestId,
            ProtocolMessages.ReplicationEvent event
    ) {
        Optional<ValidationError> validationError = ProtocolValidator.validateReplicationEvent(event);
        if (validationError.isPresent()) {
            ValidationError error = validationError.get();
            return ProtocolMessages.NodeResponse.error(requestId, error.errorCode(), error.message());
        }

        if (registerAndCheckDuplicate(event.operationId())) {
            return ProtocolMessages.NodeResponse.ok(requestId);
        }

        applyReplicationDelayIfConfigured();
        if (event.operationType() == OperationType.PUT) {
            keyValueStore.put(event.key(), event.value());
            return ProtocolMessages.NodeResponse.ok(requestId);
        }

        return ProtocolMessages.NodeResponse.error(
                requestId,
                ErrorCode.BAD_REQUEST,
                "Unsupported replication operation type: " + event.operationType()
        );
    }

    public void handleReplicationAck(ProtocolMessages.ReplicationAck ack) {
        replicationCoordinator.handleReplicationAck(ack);
    }

    private boolean isLeaderNode() {
        String leaderNodeId = clusterState.getLeaderNodeId();
        return leaderNodeId == null || leaderNodeId.equals(nodeId);
    }

    private boolean registerAndCheckDuplicate(String operationId) {
        long now = System.currentTimeMillis();
        long expiration = now + SEEN_OPERATION_TTL_MS;

        while (true) {
            Long previousExpiration = seenOperationExpirations.get(operationId);
            if (previousExpiration == null) {
                if (seenOperationExpirations.putIfAbsent(operationId, expiration) == null) {
                    cleanupSeenOperationsIfNeeded(now);
                    return false;
                }
                continue;
            }

            if (previousExpiration > now) {
                cleanupSeenOperationsIfNeeded(now);
                return true;
            }

            if (seenOperationExpirations.replace(operationId, previousExpiration, expiration)) {
                cleanupSeenOperationsIfNeeded(now);
                return false;
            }
        }
    }

    private void cleanupSeenOperationsIfNeeded(long now) {
        int tick = dedupCleanupTicker.incrementAndGet();
        if (tick % DEDUP_CLEANUP_EVERY_N_OPERATIONS != 0) {
            return;
        }

        seenOperationExpirations.entrySet().removeIf(entry -> entry.getValue() <= now);
    }

    private void applyReplicationDelayIfConfigured() {
        int min = clusterState.getClusterConfig().replicationDelayMinMs();
        int max = clusterState.getClusterConfig().replicationDelayMaxMs();
        if (min <= 0 && max <= 0) {
            return;
        }
        if (max < min) {
            return;
        }

        int delay = min == max ? min : ThreadLocalRandom.current().nextInt(min, max + 1);
        if (delay <= 0) {
            return;
        }

        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
