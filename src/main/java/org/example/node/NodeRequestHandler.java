package org.example.node;

import com.fasterxml.jackson.databind.JsonNode;
import org.example.cluster.ClusterState;
import org.example.node.storage.HintStore;
import org.example.node.storage.KeyValueStore;
import org.example.node.storage.LeaderlessStore;
import org.example.node.storage.VersionedKeyValueStore;
import org.example.node.storage.VersionedValue;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants;
import org.example.protocol.ProtocolConstants.ErrorCode;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.OperationType;
import org.example.protocol.ProtocolValidator;
import org.example.protocol.ValidationError;
import org.example.protocol.model.ProtocolMessages;
import org.example.replication.LeaderlessReplicationCoordinator;
import org.example.replication.MultiLeaderReplicationCoordinator;
import org.example.replication.ReplicationCoordinator;

import java.util.Optional;
import java.util.Set;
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

    private MultiLeaderReplicationCoordinator multiLeaderCoordinator;
    private VersionedKeyValueStore versionedStore;
    private LeaderlessReplicationCoordinator leaderlessCoordinator;
    private LeaderlessStore leaderlessStore;
    private HintStore hintStore;

    public void setMultiLeaderCoordinator(MultiLeaderReplicationCoordinator coordinator) {
        this.multiLeaderCoordinator = coordinator;
    }

    public void setVersionedStore(VersionedKeyValueStore store) {
        this.versionedStore = store;
    }

    public void setLeaderlessCoordinator(LeaderlessReplicationCoordinator coordinator) {
        this.leaderlessCoordinator = coordinator;
    }

    public void setLeaderlessStore(LeaderlessStore store) {
        this.leaderlessStore = store;
    }

    public void setHintStore(HintStore store) {
        this.hintStore = store;
    }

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
            if (isLeaderlessMode() && leaderlessCoordinator != null) {
                return leaderlessCoordinator.handleClientPut(request, clusterState);
            }
            return handlePut(request);
        }
        if (type == MessageType.CLIENT_GET) {
            if (isLeaderlessMode() && leaderlessCoordinator != null) {
                return leaderlessCoordinator.handleClientGet(request, clusterState);
            }
            if (isMultiMode() && versionedStore != null) {
                VersionedValue vv = versionedStore.getVersioned(request.key());
                if (vv == null) {
                    return ProtocolMessages.NodeResponse.okWithValue(request.requestId(), null);
                }
                java.util.Map<String, java.util.Map<String, Object>> vPayload = new java.util.LinkedHashMap<>();
                java.util.Map<String, Object> entry = new java.util.LinkedHashMap<>();
                entry.put("value", vv.value());
                entry.put("lamport", vv.lamport());
                entry.put("nodeId", vv.nodeId());
                vPayload.put(request.key(), entry);
                return new ProtocolMessages.NodeResponse(request.requestId(),
                        ProtocolConstants.ResponseStatus.OK, null, null, null,
                        vv.value(), null, vPayload);
            }
            return ProtocolMessages.NodeResponse.okWithValue(request.requestId(), keyValueStore.get(request.key()));
        }
        if (type == MessageType.CLIENT_DUMP) {
            if (isLeaderlessMode() && leaderlessCoordinator != null) {
                return leaderlessCoordinator.handleDump(request.requestId());
            }
            if (isMultiMode() && versionedStore != null) {
                java.util.Map<String, VersionedValue> data = versionedStore.dumpVersioned();
                java.util.Map<String, String> plainPayload = new java.util.HashMap<>();
                java.util.Map<String, java.util.Map<String, Object>> vPayload = new java.util.LinkedHashMap<>();
                for (var e : data.entrySet()) {
                    plainPayload.put(e.getKey(), e.getValue().value());
                    java.util.Map<String, Object> entry = new java.util.LinkedHashMap<>();
                    entry.put("value", e.getValue().value());
                    entry.put("lamport", e.getValue().lamport());
                    entry.put("nodeId", e.getValue().nodeId());
                    vPayload.put(e.getKey(), entry);
                }
                return new ProtocolMessages.NodeResponse(request.requestId(),
                        ProtocolConstants.ResponseStatus.OK, null, null, null,
                        null, java.util.Map.copyOf(plainPayload), vPayload);
            }
            return ProtocolMessages.NodeResponse.okWithPayload(request.requestId(), keyValueStore.dump());
        }

        if (type == MessageType.CLIENT_DUMP_HINTS) {
            if (leaderlessCoordinator != null) {
                return leaderlessCoordinator.handleDumpHints(request.requestId());
            }
            return ProtocolMessages.NodeResponse.error(request.requestId(), ErrorCode.BAD_REQUEST, "Not in leaderless mode");
        }

        return ProtocolMessages.NodeResponse.error(
                request.requestId(),
                ErrorCode.BAD_REQUEST,
                "Unsupported client request type: " + type
        );
    }

    private boolean isMultiMode() {
        ClusterConfig config = clusterState.getClusterConfig();
        return config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI;
    }

    private boolean isLeaderlessMode() {
        ClusterConfig config = clusterState.getClusterConfig();
        return config != null && config.mode() == ProtocolConstants.ClusterMode.LEADERLESS;
    }

    private ProtocolMessages.NodeResponse handlePut(ProtocolMessages.ClientRequest request) {
        ClusterConfig config = clusterState.getClusterConfig();
        boolean isMulti = config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI;

        if (isMulti) {
            return handleMultiPut(request);
        }

        // Single-leader mode (original behaviour)
        if (!isLeaderNode()) {
            return ProtocolMessages.NodeResponse.notLeader(request.requestId(), clusterState.getLeaderNodeId());
        }
        return replicationCoordinator.handleClientPut(request, clusterState);
    }

    private ProtocolMessages.NodeResponse handleMultiPut(ProtocolMessages.ClientRequest request) {
        ClusterConfig config = clusterState.getClusterConfig();
        Set<String> leaders = config.leaderNodeIds();
        if (leaders == null || !leaders.contains(nodeId)) {
            // This is a follower — return NOT_LEADER_FOR_WRITE with a hint
            String anyLeader = leaders != null && !leaders.isEmpty()
                    ? leaders.iterator().next() : null;
            return ProtocolMessages.NodeResponse.notLeaderForWrite(request.requestId(), anyLeader);
        }

        if (multiLeaderCoordinator == null) {
            return ProtocolMessages.NodeResponse.error(request.requestId(),
                    ErrorCode.BAD_REQUEST, "Multi-leader coordinator not initialized");
        }

        return multiLeaderCoordinator.handleClientPut(request);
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
            System.out.printf("[%s] REPL_PUT operationId=%s DUPLICATE — skipped%n", nodeId, event.operationId());
            return ProtocolMessages.NodeResponse.ok(requestId);
        }

        ClusterConfig config = clusterState.getClusterConfig();
        boolean isMulti = config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI;

        if (isMulti && multiLeaderCoordinator != null && event.version() != null) {
            multiLeaderCoordinator.handleReplicationEvent(event);
            return ProtocolMessages.NodeResponse.ok(requestId);
        }

        // Single-leader mode
        applyReplicationDelayIfConfigured();
        if (event.operationType() == OperationType.PUT) {
            keyValueStore.put(event.key(), event.value());
            System.out.printf("[%s] REPL_PUT (single) key=%s value=%s from=%s%n",
                    nodeId, event.key(), event.value(), event.originNodeId());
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

    public ProtocolMessages.NodeResponse handleLeaderlessMessage(MessageType type, JsonNode root, String requestId) {
        if (leaderlessCoordinator == null) {
            return ProtocolMessages.NodeResponse.error(requestId, ErrorCode.BAD_REQUEST, "Leaderless mode not initialized");
        }
        switch (type) {
            case REPL_WRITE: return leaderlessCoordinator.handleReplicationWrite(root, requestId);
            case READ_QUERY: return leaderlessCoordinator.handleReadQuery(root, requestId);
            case HINTED_HANDOFF_TRANSFER: return leaderlessCoordinator.handleHintedHandoffTransfer(root, requestId);
            case RUN_HINTED_HANDOFF: return leaderlessCoordinator.handleRunHintedHandoff(requestId);
            case MERKLE_ROOT_REQUEST: return leaderlessCoordinator.handleMerkleRootRequest(requestId);
            case MERKLE_DIFF_REQUEST: return leaderlessCoordinator.handleMerkleDiffRequest(root, requestId);
            case MERKLE_RECORDS_TRANSFER: return leaderlessCoordinator.handleMerkleRecordsTransfer(root, requestId);
            case WIPE_DATA: return leaderlessCoordinator.handleWipeData(requestId);
            default: return ProtocolMessages.NodeResponse.error(requestId, ErrorCode.BAD_REQUEST, "Unsupported leaderless message: " + type);
        }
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
