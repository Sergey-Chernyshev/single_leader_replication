package org.example.replication;

import com.fasterxml.jackson.databind.JsonNode;
import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.node.storage.HintRecord;
import org.example.node.storage.HintStore;
import org.example.node.storage.LamportClock;
import org.example.node.storage.LeaderlessStore;
import org.example.node.storage.LeaderlessVersionedValue;
import org.example.node.storage.MerkleTree;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants;
import org.example.protocol.ProtocolConstants.ErrorCode;
import org.example.protocol.ProtocolConstants.ResponseStatus;
import org.example.protocol.ProtocolConstants.WriteQuorumMode;
import org.example.protocol.model.ProtocolMessages;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class LeaderlessReplicationCoordinator {
    private static final long SEEN_OPERATION_TTL_MS = 5 * 60_000L;
    private static final int DEDUP_CLEANUP_EVERY_N_OPERATIONS = 128;
    private static final int CONNECT_TIMEOUT_MS = 2000;
    private static final int READ_TIMEOUT_MS = 10_500;
    private static final long QUORUM_TIMEOUT_MS = 5_000L;

    private final String nodeId;
    private final ClusterState clusterState;
    private final LeaderlessStore leaderlessStore;
    private final HintStore hintStore;
    private final LamportClock lamportClock;
    private final LeaderlessRpcClient rpcClient;
    private final ExecutorService executor;

    private final ConcurrentMap<String, Long> seenOperationExpirations = new ConcurrentHashMap<>();
    private final AtomicInteger dedupCleanupTicker = new AtomicInteger();

    public LeaderlessReplicationCoordinator(
            String nodeId,
            ClusterState clusterState,
            LeaderlessStore leaderlessStore,
            HintStore hintStore,
            LamportClock lamportClock,
            JsonLineCodec codec
    ) {
        this.nodeId = nodeId;
        this.clusterState = clusterState;
        this.leaderlessStore = leaderlessStore;
        this.hintStore = hintStore;
        this.lamportClock = lamportClock;
        this.rpcClient = new LeaderlessRpcClient(codec, CONNECT_TIMEOUT_MS, READ_TIMEOUT_MS);
        this.executor = Executors.newCachedThreadPool(
                r -> new Thread(r, "leaderless-worker-" + nodeId)
        );
    }

    public void shutdown() {
        executor.shutdownNow();
    }

    // ======================== Write Path ========================

    public ProtocolMessages.NodeResponse handleClientPut(
            ProtocolMessages.ClientRequest request,
            ClusterState clusterState
    ) {
        if (request.key() == null || request.value() == null) {
            return ProtocolMessages.NodeResponse.error(request.requestId(),
                    ErrorCode.BAD_REQUEST, "key and value must not be null");
        }

        long lamport = lamportClock.tick();
        String operationId = UUID.randomUUID().toString();

        ClusterConfig config = clusterState.getClusterConfig();
        Set<String> homeReplicaIds = config.homeReplicaIds();
        Set<String> spareNodeIds = config.spareNodeIds();
        int W = config.writeQuorum();
        WriteQuorumMode quorumMode = config.writeQuorumMode();

        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();

        // Fan out REPL_WRITE to all 5 home replicas in parallel
        List<CompletableFuture<Boolean>> futures = new ArrayList<>();
        List<String> homeNodeIdList = new ArrayList<>(homeReplicaIds);

        for (String homeNodeId : homeNodeIdList) {
            CompletableFuture<Boolean> future = CompletableFuture.supplyAsync(() -> {
                applyReplicationDelayIfConfigured(config);
                if (homeNodeId.equals(this.nodeId)) {
                    LeaderlessVersionedValue vv = new LeaderlessVersionedValue(
                            request.value(), lamport, this.nodeId, operationId);
                    leaderlessStore.putIfNewer(request.key(), vv);
                    return true;
                } else {
                    NodeEndpoint endpoint = members.get(homeNodeId);
                    if (endpoint == null) return false;
                    return rpcClient.sendReplicationWrite(endpoint, operationId,
                            request.key(), request.value(), lamport, this.nodeId,
                            this.nodeId, false, null);
                }
            }, executor);
            futures.add(future);
        }

        // Collect results with timeout
        int homeAcks = 0;
        List<String> failedHomeNodeIds = new ArrayList<>();
        for (int i = 0; i < futures.size(); i++) {
            try {
                Boolean success = futures.get(i).get(QUORUM_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (Boolean.TRUE.equals(success)) {
                    homeAcks++;
                } else {
                    failedHomeNodeIds.add(homeNodeIdList.get(i));
                }
            } catch (Exception e) {
                failedHomeNodeIds.add(homeNodeIdList.get(i));
            }
        }

        if (homeAcks >= W) {
            return ProtocolMessages.NodeResponse.ok(request.requestId());
        }

        // STRICT mode: not enough home ACKs = failure
        if (quorumMode == WriteQuorumMode.STRICT) {
            return ProtocolMessages.NodeResponse.error(request.requestId(),
                    ErrorCode.NOT_ENOUGH_REPLICAS,
                    "Not enough home replica ACKs: got " + homeAcks + " need " + W);
        }

        // SLOPPY mode: try spare nodes
        int totalAcks = homeAcks;
        int failedIdx = 0;
        List<String> spareNodeIdList = new ArrayList<>(spareNodeIds);

        for (String spareId : spareNodeIdList) {
            if (totalAcks >= W) break;
            if (failedIdx >= failedHomeNodeIds.size()) break;

            String intendedHome = failedHomeNodeIds.get(failedIdx);
            failedIdx++;

            NodeEndpoint spareEndpoint = members.get(spareId);
            if (spareEndpoint == null) continue;

            try {
                applyReplicationDelayIfConfigured(config);
                boolean spareAck = rpcClient.sendReplicationWrite(spareEndpoint, operationId,
                        request.key(), request.value(), lamport, this.nodeId,
                        this.nodeId, true, intendedHome);
                if (spareAck) {
                    totalAcks++;
                }
            } catch (Exception e) {
                // spare node failed too
            }
        }

        if (totalAcks >= W) {
            return ProtocolMessages.NodeResponse.ok(request.requestId());
        }

        return ProtocolMessages.NodeResponse.error(request.requestId(),
                ErrorCode.NOT_ENOUGH_REPLICAS,
                "Not enough total ACKs (home+spare): got " + totalAcks + " need " + W);
    }

    // ======================== Read Path ========================

    public ProtocolMessages.NodeResponse handleClientGet(
            ProtocolMessages.ClientRequest request,
            ClusterState clusterState
    ) {
        ClusterConfig config = clusterState.getClusterConfig();
        int R = config.readQuorum();
        Set<String> homeReplicaIds = config.homeReplicaIds();
        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();

        // Fan out READ_QUERY to all 5 home replicas
        List<String> homeNodeIdList = new ArrayList<>(homeReplicaIds);
        List<CompletableFuture<ReadResult>> futures = new ArrayList<>();

        for (String homeNodeId : homeNodeIdList) {
            CompletableFuture<ReadResult> future = CompletableFuture.supplyAsync(() -> {
                if (homeNodeId.equals(this.nodeId)) {
                    LeaderlessVersionedValue vv = leaderlessStore.get(request.key());
                    if (vv == null) {
                        return new ReadResult(homeNodeId, null, null, 0, null, null, true);
                    }
                    return new ReadResult(homeNodeId, vv.value(), vv.nodeId(),
                            vv.lamport(), vv.operationId(), vv, true);
                } else {
                    NodeEndpoint endpoint = members.get(homeNodeId);
                    if (endpoint == null) return null;
                    ProtocolMessages.NodeResponse resp = rpcClient.sendReadQuery(
                            endpoint, request.key(), this.nodeId);
                    if (resp == null || resp.status() != ResponseStatus.OK) return null;
                    return parseReadResult(homeNodeId, resp);
                }
            }, executor);
            futures.add(future);
        }

        // Collect R responses
        List<ReadResult> responses = new ArrayList<>();
        for (CompletableFuture<ReadResult> future : futures) {
            try {
                ReadResult result = future.get(QUORUM_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (result != null) {
                    responses.add(result);
                }
            } catch (Exception e) {
                // timeout or failure
            }
        }

        if (responses.size() < R) {
            return ProtocolMessages.NodeResponse.error(request.requestId(),
                    ErrorCode.NOT_ENOUGH_REPLICAS,
                    "Not enough read responses: got " + responses.size() + " need " + R);
        }

        // Find the response with the highest version
        ReadResult freshest = null;
        for (ReadResult rr : responses) {
            if (rr.value == null && freshest != null) continue;
            if (freshest == null || isNewer(rr, freshest)) {
                freshest = rr;
            }
        }

        if (freshest == null || freshest.value == null) {
            return ProtocolMessages.NodeResponse.okWithValue(request.requestId(), null);
        }

        // Async read-repair for stale replicas
        final ReadResult fresh = freshest;
        executor.submit(() -> performReadRepair(request.key(), fresh, responses, members));

        return ProtocolMessages.NodeResponse.okWithValue(request.requestId(), freshest.value);
    }

    private boolean isNewer(ReadResult a, ReadResult b) {
        if (a.value == null) return false;
        if (b.value == null) return true;
        if (a.lamport != b.lamport) return a.lamport > b.lamport;
        if (a.versionNodeId == null) return false;
        if (b.versionNodeId == null) return true;
        return a.versionNodeId.compareTo(b.versionNodeId) > 0;
    }

    private void performReadRepair(String key, ReadResult fresh, List<ReadResult> allResponses,
                                    Map<String, NodeEndpoint> members) {
        for (ReadResult rr : allResponses) {
            if (rr.nodeId.equals(fresh.nodeId)) continue;
            boolean stale = false;
            if (rr.value == null && fresh.value != null) {
                stale = true;
            } else if (rr.value != null && fresh.value != null) {
                if (rr.lamport < fresh.lamport) {
                    stale = true;
                } else if (rr.lamport == fresh.lamport) {
                    if (rr.versionNodeId == null || (fresh.versionNodeId != null
                            && rr.versionNodeId.compareTo(fresh.versionNodeId) < 0)) {
                        stale = true;
                    }
                }
            }
            if (stale) {
                NodeEndpoint endpoint = members.get(rr.nodeId);
                if (endpoint == null) continue;
                String repairOpId = UUID.randomUUID().toString();
                rpcClient.sendReplicationWrite(endpoint, repairOpId, key,
                        fresh.value, fresh.lamport, fresh.versionNodeId,
                        this.nodeId, false, null);
            }
        }
    }

    private ReadResult parseReadResult(String homeNodeId, ProtocolMessages.NodeResponse resp) {
        Map<String, Map<String, Object>> vp = resp.versionedPayload();
        if (vp == null || vp.isEmpty()) {
            return new ReadResult(homeNodeId, resp.value(), null, 0, null, null, true);
        }
        // Take the first entry from versionedPayload
        Map.Entry<String, Map<String, Object>> entry = vp.entrySet().iterator().next();
        Map<String, Object> data = entry.getValue();
        String value = data.get("value") != null ? String.valueOf(data.get("value")) : null;
        long lamport = data.get("lamport") != null ? ((Number) data.get("lamport")).longValue() : 0;
        String vNodeId = data.get("nodeId") != null ? String.valueOf(data.get("nodeId")) : null;
        String operationId = data.get("operationId") != null ? String.valueOf(data.get("operationId")) : null;
        boolean found = data.get("found") == null || Boolean.parseBoolean(String.valueOf(data.get("found")));
        if (!found) {
            return new ReadResult(homeNodeId, null, null, 0, null, null, false);
        }
        return new ReadResult(homeNodeId, value, vNodeId, lamport, operationId, null, true);
    }

    // ======================== Incoming Message Handlers ========================

    public ProtocolMessages.NodeResponse handleReplicationWrite(JsonNode root, String requestId) {
        String operationId = readText(root, "operationId");
        String key = readText(root, "key");
        String value = readText(root, "value");

        JsonNode versionNode = root.get("version");
        long lamport = 0;
        String versionNodeId = null;
        if (versionNode != null && !versionNode.isNull()) {
            lamport = versionNode.has("lamport") ? versionNode.get("lamport").asLong(0) : 0;
            versionNodeId = readText(versionNode, "nodeId");
        }

        boolean isHint = root.has("isHint") && root.get("isHint").asBoolean(false);
        String intendedHomeNodeId = readText(root, "intendedHomeNodeId");

        // Dedup check
        if (registerAndCheckDuplicate(operationId)) {
            return ProtocolMessages.NodeResponse.ok(requestId);
        }

        // Apply replication delay
        ClusterConfig config = clusterState.getClusterConfig();
        applyReplicationDelayIfConfigured(config);

        // Update lamport clock
        lamportClock.update(lamport);

        if (isHint) {
            // Store as hint
            HintRecord hint = new HintRecord(key, value, lamport, versionNodeId,
                    operationId, intendedHomeNodeId);
            hintStore.addHint(hint);
            System.out.printf("[%s] HINT stored key=%s for homeNode=%s%n",
                    nodeId, key, intendedHomeNodeId);
        } else {
            // Apply to leaderless store
            LeaderlessVersionedValue vv = new LeaderlessVersionedValue(
                    value, lamport, versionNodeId, operationId);
            leaderlessStore.putIfNewer(key, vv);
            System.out.printf("[%s] REPL_WRITE applied key=%s value=%s version=(%d, %s)%n",
                    nodeId, key, value, lamport, versionNodeId);
        }

        return ProtocolMessages.NodeResponse.ok(requestId);
    }

    public ProtocolMessages.NodeResponse handleReadQuery(JsonNode root, String requestId) {
        String key = readText(root, "key");
        LeaderlessVersionedValue vv = leaderlessStore.get(key);

        Map<String, Map<String, Object>> vPayload = new LinkedHashMap<>();
        Map<String, Object> entry = new LinkedHashMap<>();
        if (vv != null) {
            entry.put("value", vv.value());
            entry.put("lamport", vv.lamport());
            entry.put("nodeId", vv.nodeId());
            entry.put("operationId", vv.operationId());
            entry.put("found", true);
        } else {
            entry.put("value", null);
            entry.put("lamport", 0);
            entry.put("nodeId", null);
            entry.put("operationId", null);
            entry.put("found", false);
        }
        vPayload.put(key != null ? key : "_", entry);

        return ProtocolMessages.NodeResponse.okWithVersionedPayload(requestId, vPayload);
    }

    public ProtocolMessages.NodeResponse handleHintedHandoffTransfer(JsonNode root, String requestId) {
        String operationId = readText(root, "operationId");
        String key = readText(root, "key");
        String value = readText(root, "value");

        JsonNode versionNode = root.get("version");
        long lamport = 0;
        String versionNodeId = null;
        if (versionNode != null && !versionNode.isNull()) {
            lamport = versionNode.has("lamport") ? versionNode.get("lamport").asLong(0) : 0;
            versionNodeId = readText(versionNode, "nodeId");
        }

        // Dedup check
        if (registerAndCheckDuplicate(operationId)) {
            return ProtocolMessages.NodeResponse.ok(requestId);
        }

        // Apply replication delay
        ClusterConfig config = clusterState.getClusterConfig();
        applyReplicationDelayIfConfigured(config);

        // Update lamport clock
        lamportClock.update(lamport);

        // Apply to store
        LeaderlessVersionedValue vv = new LeaderlessVersionedValue(
                value, lamport, versionNodeId, operationId);
        leaderlessStore.putIfNewer(key, vv);

        System.out.printf("[%s] HINTED_HANDOFF_TRANSFER applied key=%s value=%s version=(%d, %s)%n",
                nodeId, key, value, lamport, versionNodeId);

        return ProtocolMessages.NodeResponse.ok(requestId);
    }

    public ProtocolMessages.NodeResponse handleRunHintedHandoff(String requestId) {
        Map<String, List<HintRecord>> allHints = hintStore.getAllHints();
        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
        int delivered = 0;

        for (Map.Entry<String, List<HintRecord>> hintsEntry : allHints.entrySet()) {
            String intendedHomeNodeId = hintsEntry.getKey();
            List<HintRecord> hints = hintsEntry.getValue();
            NodeEndpoint target = members.get(intendedHomeNodeId);
            if (target == null) continue;

            for (HintRecord hint : hints) {
                boolean ack = rpcClient.sendHintedHandoffTransfer(
                        target, hint.operationId(), hint.key(), hint.value(),
                        hint.lamport(), hint.nodeId(), hint.intendedHomeNodeId(),
                        this.nodeId);
                if (ack) {
                    hintStore.removeHint(hint.operationId());
                    delivered++;
                }
            }
        }

        return ProtocolMessages.NodeResponse.okWithValue(requestId, String.valueOf(delivered));
    }

    public ProtocolMessages.NodeResponse handleMerkleRootRequest(String requestId) {
        MerkleTree tree = MerkleTree.build(leaderlessStore);
        return ProtocolMessages.NodeResponse.okWithValue(requestId, tree.getRootHash());
    }

    public ProtocolMessages.NodeResponse handleMerkleDiffRequest(JsonNode root, String requestId) {
        // Parse sender's leaf hashes
        JsonNode leafHashesNode = root.get("leafHashes");
        Map<Integer, String> senderLeafHashes = new LinkedHashMap<>();
        if (leafHashesNode != null && leafHashesNode.isObject()) {
            var fields = leafHashesNode.fields();
            while (fields.hasNext()) {
                var field = fields.next();
                senderLeafHashes.put(Integer.parseInt(field.getKey()), field.getValue().asText());
            }
        }

        // Build local Merkle tree
        MerkleTree localTree = MerkleTree.build(leaderlessStore);
        List<Integer> differingBuckets = localTree.findDifferingBuckets(senderLeafHashes);

        // Build response with bucket data
        Map<String, Map<String, Object>> vPayload = new LinkedHashMap<>();
        for (int bucketIdx : differingBuckets) {
            List<Map.Entry<String, LeaderlessVersionedValue>> entries =
                    leaderlessStore.getBucket(bucketIdx);
            Map<String, Object> bucketData = new LinkedHashMap<>();
            List<Map<String, Object>> records = new ArrayList<>();
            for (Map.Entry<String, LeaderlessVersionedValue> entry : entries) {
                Map<String, Object> record = new LinkedHashMap<>();
                LeaderlessVersionedValue vv = entry.getValue();
                record.put("key", entry.getKey());
                record.put("value", vv.value());
                record.put("lamport", vv.lamport());
                record.put("nodeId", vv.nodeId());
                record.put("operationId", vv.operationId());
                records.add(record);
            }
            bucketData.put("records", records);
            vPayload.put(String.valueOf(bucketIdx), bucketData);
        }

        return ProtocolMessages.NodeResponse.okWithVersionedPayload(requestId, vPayload);
    }

    public ProtocolMessages.NodeResponse handleMerkleRecordsTransfer(JsonNode root, String requestId) {
        JsonNode recordsNode = root.get("records");
        int applied = 0;
        if (recordsNode != null && recordsNode.isArray()) {
            for (JsonNode recordNode : recordsNode) {
                String key = readText(recordNode, "key");
                String value = readText(recordNode, "value");
                long lamport = recordNode.has("lamport") ? recordNode.get("lamport").asLong(0) : 0;
                String vNodeId = readText(recordNode, "nodeId");
                String operationId = readText(recordNode, "operationId");

                lamportClock.update(lamport);
                LeaderlessVersionedValue vv = new LeaderlessVersionedValue(
                        value, lamport, vNodeId, operationId);
                if (leaderlessStore.putIfNewer(key, vv)) {
                    applied++;
                }
            }
        }

        return ProtocolMessages.NodeResponse.okWithValue(requestId, String.valueOf(applied));
    }

    public ProtocolMessages.NodeResponse handleWipeData(String requestId) {
        leaderlessStore.clear();
        hintStore.clear();
        return ProtocolMessages.NodeResponse.ok(requestId);
    }

    public ProtocolMessages.NodeResponse handleDump(String requestId) {
        Map<String, LeaderlessVersionedValue> data = leaderlessStore.dump();
        Map<String, String> plainPayload = new LinkedHashMap<>();
        Map<String, Map<String, Object>> vPayload = new LinkedHashMap<>();

        for (Map.Entry<String, LeaderlessVersionedValue> entry : data.entrySet()) {
            LeaderlessVersionedValue vv = entry.getValue();
            plainPayload.put(entry.getKey(), vv.value());
            Map<String, Object> vEntry = new LinkedHashMap<>();
            vEntry.put("value", vv.value());
            vEntry.put("lamport", vv.lamport());
            vEntry.put("nodeId", vv.nodeId());
            vEntry.put("operationId", vv.operationId());
            vPayload.put(entry.getKey(), vEntry);
        }

        return new ProtocolMessages.NodeResponse(requestId,
                ProtocolConstants.ResponseStatus.OK, null, null, null,
                null, Map.copyOf(plainPayload), vPayload);
    }

    public ProtocolMessages.NodeResponse handleDumpHints(String requestId) {
        Map<String, List<HintRecord>> allHints = hintStore.getAllHints();
        Map<String, Map<String, Object>> vPayload = new LinkedHashMap<>();

        for (Map.Entry<String, List<HintRecord>> hintsEntry : allHints.entrySet()) {
            String homeNodeId = hintsEntry.getKey();
            List<HintRecord> hints = hintsEntry.getValue();
            Map<String, Object> hintsData = new LinkedHashMap<>();
            List<Map<String, Object>> hintsList = new ArrayList<>();
            for (HintRecord hint : hints) {
                Map<String, Object> h = new LinkedHashMap<>();
                h.put("key", hint.key());
                h.put("value", hint.value());
                h.put("lamport", hint.lamport());
                h.put("nodeId", hint.nodeId());
                h.put("operationId", hint.operationId());
                h.put("intendedHomeNodeId", hint.intendedHomeNodeId());
                hintsList.add(h);
            }
            hintsData.put("hints", hintsList);
            vPayload.put(homeNodeId, hintsData);
        }

        return ProtocolMessages.NodeResponse.okWithVersionedPayload(requestId, vPayload);
    }

    // ======================== Dedup Logic ========================

    private boolean registerAndCheckDuplicate(String operationId) {
        if (operationId == null) return false;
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
        if (tick % DEDUP_CLEANUP_EVERY_N_OPERATIONS != 0) return;
        seenOperationExpirations.entrySet().removeIf(entry -> entry.getValue() <= now);
    }

    // ======================== Utility ========================

    private void applyReplicationDelayIfConfigured(ClusterConfig config) {
        if (config == null) return;
        int min = config.replicationDelayMinMs();
        int max = config.replicationDelayMaxMs();
        if (min <= 0 && max <= 0) return;
        if (max < min) return;
        int delay = min == max ? min : ThreadLocalRandom.current().nextInt(min, max + 1);
        if (delay <= 0) return;
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private String readText(JsonNode root, String fieldName) {
        JsonNode node = root.get(fieldName);
        if (node == null || node.isNull()) return null;
        return node.asText();
    }

    // ======================== Internal Classes ========================

    private static class ReadResult {
        final String nodeId;
        final String value;
        final String versionNodeId;
        final long lamport;
        final String operationId;
        final LeaderlessVersionedValue rawValue;
        final boolean responded;

        ReadResult(String nodeId, String value, String versionNodeId, long lamport,
                   String operationId, LeaderlessVersionedValue rawValue, boolean responded) {
            this.nodeId = nodeId;
            this.value = value;
            this.versionNodeId = versionNodeId;
            this.lamport = lamport;
            this.operationId = operationId;
            this.rawValue = rawValue;
            this.responded = responded;
        }
    }
}
