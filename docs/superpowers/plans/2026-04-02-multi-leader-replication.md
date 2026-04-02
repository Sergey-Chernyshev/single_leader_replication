# Multi-Leader Replication (ДЗ3) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extend the single-leader KV store with multi-leader mode: 4 leaders, 6 followers, Lamport Clock versioning, LWW conflict resolution, and three replication topologies (mesh, ring, star).

**Architecture:** Extend existing `ClusterConfig` with mode/topology/leaders fields. Replace `KeyValueStore` storage with `VersionedValue` entries carrying Lamport timestamps. Create a new `MultiLeaderReplicationCoordinator` that handles topology-based forwarding alongside the existing single-leader coordinator, selected at runtime by mode. Keep all existing single-leader behaviour intact.

**Tech Stack:** Java 21, Gradle, Jackson JSON, TCP sockets (existing).

---

## File Structure

### New Files
- `src/main/java/org/example/node/storage/VersionedValue.java` — record: value + version (lamport, nodeId)
- `src/main/java/org/example/node/storage/LamportClock.java` — thread-safe Lamport counter
- `src/main/java/org/example/node/storage/VersionedKeyValueStore.java` — KV store with LWW conflict resolution
- `src/main/java/org/example/replication/MultiLeaderReplicationCoordinator.java` — topology-aware replication for multi mode
- `src/main/java/org/example/replication/TopologyRouter.java` — determines replication targets per topology (mesh/ring/star)

### Modified Files
- `src/main/java/org/example/protocol/ProtocolConstants.java` — add ErrorCode `NOT_LEADER_FOR_WRITE`, enums `ClusterMode`, `Topology`
- `src/main/java/org/example/protocol/ClusterConfig.java` — add fields: mode, topology, starCenterId, leaderNodeIds
- `src/main/java/org/example/protocol/model/ProtocolMessages.java` — extend `ReplicationEvent` with `sourceNodeId`, `version`; extend `NodeResponse` with `versionedPayload`; add `Version` record
- `src/main/java/org/example/protocol/ProtocolValidator.java` — validate multi-leader config, topology, version fields
- `src/main/java/org/example/cluster/ClusterState.java` — add `getLeaderNodeIds()`, `getMode()`, `getTopology()`, `getStarCenterId()` convenience methods
- `src/main/java/org/example/node/NodeRequestHandler.java` — multi-mode PUT routing (leader check via set), forwarding of REPL_PUT, versioned storage in multi mode
- `src/main/java/org/example/node/NodeApp.java` — create correct coordinator based on mode (or a delegating coordinator)
- `src/main/java/org/example/node/network/JsonLineCodec.java` — parse/serialize version, sourceNodeId, mode, topology, leaderNodeIds, versionedPayload
- `src/main/java/org/example/node/network/NodeTcpServer.java` — (no change expected, handleLine dispatches already)
- `src/main/java/org/example/replication/ReplicationRpcClient.java` — add `sendMultiLeaderReplicationPut()` with version + sourceNodeId fields
- `src/main/java/org/example/cli/CliApp.java` — new commands: setMode, setTopology, setStarCenter, getAll, clusterDump; setLeaders (first 4 added nodes auto-assigned)
- `src/main/java/org/example/benchmark/BenchmarkRunner.java` — extend for multi-leader: topology param, keySpace param, convergence time measurement, 12 required runs

### New Documentation Files (required by spec)
- `demo-scenario.md`
- `report.md`
- `benchmarks/` (results)

---

## Task 1: Extend Protocol Constants and ClusterConfig

**Files:**
- Modify: `src/main/java/org/example/protocol/ProtocolConstants.java`
- Modify: `src/main/java/org/example/protocol/ClusterConfig.java`

- [ ] **Step 1: Add enums to ProtocolConstants**

In `ProtocolConstants.java`, add inside the class:

```java
public enum ClusterMode {
    SINGLE,
    MULTI
}

public enum Topology {
    MESH,
    RING,
    STAR
}
```

Add to `ErrorCode` enum:
```java
NOT_LEADER_FOR_WRITE,
INVALID_MODE,
INVALID_TOPOLOGY,
INVALID_CONFIG
```

- [ ] **Step 2: Extend ClusterConfig**

Replace `ClusterConfig.java` with:

```java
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

    // Convenience: build new config with only changed fields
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
}
```

- [ ] **Step 3: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -30`

Expected: Compilation errors in files that call `ClusterConfig` constructor with old signature. This is expected — we fix them in next steps.

- [ ] **Step 4: Fix all existing ClusterConfig constructor calls**

Every place that creates `ClusterConfig(replicationMode, rf, semiSyncAcks, delayMin, delayMax)` needs the 4 new fields appended: `ClusterMode.SINGLE, Topology.MESH, null, Set.of()`.

Files affected:
- `CliApp.java` — `setReplication()`, `setRf()`, `setSemiSyncAcks()`, `setReplicationDelay()`, `run()` (defaults)
- `BenchmarkRunner.java` — `runSingleBenchmark()` creates `ClusterConfig`
- `DefaultReplicationCoordinator.java` — `safeClusterConfig()` calls `ClusterConfig.defaults()` (already OK)

In each old constructor call, append `, ClusterMode.SINGLE, Topology.MESH, null, Set.of()` or use the `withDelays`/etc convenience methods.

Add imports: `import org.example.protocol.ProtocolConstants.ClusterMode;` and `import org.example.protocol.ProtocolConstants.Topology;` and `import java.util.Set;` where needed.

- [ ] **Step 5: Verify compilation succeeds**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -10`

Expected: BUILD SUCCESSFUL

- [ ] **Step 6: Commit**

```bash
git add -A && git commit -m "feat: extend ClusterConfig with mode, topology, starCenter, leaderNodeIds"
```

---

## Task 2: Version Model and Lamport Clock

**Files:**
- Create: `src/main/java/org/example/node/storage/VersionedValue.java`
- Create: `src/main/java/org/example/node/storage/LamportClock.java`

- [ ] **Step 1: Create VersionedValue**

```java
package org.example.node.storage;

public record VersionedValue(String value, long lamport, String nodeId) {

    /**
     * LWW comparison: higher lamport wins; tie-break by nodeId (lexicographic).
     * Returns true if this version is newer than other.
     */
    public boolean isNewerThan(VersionedValue other) {
        if (other == null) return true;
        if (this.lamport != other.lamport) return this.lamport > other.lamport;
        return this.nodeId.compareTo(other.nodeId) > 0;
    }
}
```

- [ ] **Step 2: Create LamportClock**

```java
package org.example.node.storage;

import java.util.concurrent.atomic.AtomicLong;

public class LamportClock {
    private final AtomicLong counter = new AtomicLong(0);

    /** Increment for local event, return new value. */
    public long tick() {
        return counter.incrementAndGet();
    }

    /** Update on receiving remote timestamp, return new local value. */
    public long update(long remoteTimestamp) {
        while (true) {
            long current = counter.get();
            long newValue = Math.max(current, remoteTimestamp) + 1;
            if (counter.compareAndSet(current, newValue)) {
                return newValue;
            }
        }
    }

    public long current() {
        return counter.get();
    }
}
```

- [ ] **Step 3: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -5`

Expected: BUILD SUCCESSFUL

- [ ] **Step 4: Commit**

```bash
git add src/main/java/org/example/node/storage/VersionedValue.java src/main/java/org/example/node/storage/LamportClock.java
git commit -m "feat: add VersionedValue record and LamportClock"
```

---

## Task 3: VersionedKeyValueStore

**Files:**
- Create: `src/main/java/org/example/node/storage/VersionedKeyValueStore.java`

- [ ] **Step 1: Create VersionedKeyValueStore**

This store implements the existing `KeyValueStore` interface (so single-leader code works unchanged via put/get/dump) but also exposes versioned operations for multi-leader mode.

```java
package org.example.node.storage;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class VersionedKeyValueStore implements KeyValueStore {
    private final ConcurrentMap<String, VersionedValue> store = new ConcurrentHashMap<>();

    // ---- KeyValueStore interface (single-leader compatibility) ----

    @Override
    public void put(String key, String value) {
        // Non-versioned put — used by single-leader mode. Overwrites unconditionally.
        store.put(key, new VersionedValue(value, 0, ""));
    }

    @Override
    public String get(String key) {
        VersionedValue vv = store.get(key);
        return vv == null ? null : vv.value();
    }

    @Override
    public Map<String, String> dump() {
        Map<String, String> result = new HashMap<>();
        for (Map.Entry<String, VersionedValue> entry : store.entrySet()) {
            result.put(entry.getKey(), entry.getValue().value());
        }
        return Map.copyOf(result);
    }

    // ---- Multi-leader versioned operations ----

    /** Put with LWW: only applies if incoming version is newer. Returns true if applied. */
    public boolean putIfNewer(String key, VersionedValue incoming) {
        while (true) {
            VersionedValue current = store.get(key);
            if (current != null && !incoming.isNewerThan(current)) {
                return false; // incoming is older — ignore
            }
            if (current == null) {
                if (store.putIfAbsent(key, incoming) == null) {
                    return true;
                }
                // CAS lost — retry
                continue;
            }
            if (store.replace(key, current, incoming)) {
                return true;
            }
            // CAS lost — retry
        }
    }

    /** Versioned put: always applies (for local leader writes). */
    public void putVersioned(String key, VersionedValue vv) {
        store.put(key, vv);
    }

    public VersionedValue getVersioned(String key) {
        return store.get(key);
    }

    /** Dump with versions — for getAll and clusterDump. */
    public Map<String, VersionedValue> dumpVersioned() {
        return Map.copyOf(new HashMap<>(store));
    }
}
```

- [ ] **Step 2: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -5`

Expected: BUILD SUCCESSFUL

- [ ] **Step 3: Commit**

```bash
git add src/main/java/org/example/node/storage/VersionedKeyValueStore.java
git commit -m "feat: add VersionedKeyValueStore with LWW conflict resolution"
```

---

## Task 4: Extend Protocol Messages

**Files:**
- Modify: `src/main/java/org/example/protocol/model/ProtocolMessages.java`

- [ ] **Step 1: Add Version record and extend ReplicationEvent**

Inside `ProtocolMessages.java`, add a `Version` record:

```java
public record Version(long lamport, String nodeId) {}
```

Replace the `ReplicationEvent` record with an extended version that includes `sourceNodeId` and `version`:

```java
public record ReplicationEvent(
        String operationId,
        String originNodeId,
        String sourceNodeId,
        OperationType operationType,
        String key,
        String value,
        Version version
) {
    // Backwards-compatible constructor for single-leader mode (no version, no sourceNodeId)
    public ReplicationEvent(
            String operationId,
            String originNodeId,
            OperationType operationType,
            String key,
            String value
    ) {
        this(operationId, originNodeId, null, operationType, key, value, null);
    }
}
```

- [ ] **Step 2: Add versionedPayload to NodeResponse**

We need dump responses in multi-leader mode to include version info. Add a field to `NodeResponse`:

```java
public record NodeResponse(
        String requestId,
        ResponseStatus status,
        ErrorCode errorCode,
        String errorMessage,
        String leaderNodeId,
        String value,
        Map<String, String> payload,
        Map<String, Map<String, Object>> versionedPayload
) {
```

Update the existing compact constructor to handle the new field:
```java
public NodeResponse(
        String requestId,
        ResponseStatus status,
        ErrorCode errorCode,
        String errorMessage,
        String leaderNodeId,
        String value,
        Map<String, String> payload,
        Map<String, Map<String, Object>> versionedPayload
) {
    this.requestId = requestId;
    this.status = status;
    this.errorCode = errorCode;
    this.errorMessage = errorMessage;
    this.leaderNodeId = leaderNodeId;
    this.value = value;
    this.payload = copyPayload(payload);
    this.versionedPayload = versionedPayload;
}
```

Update all existing static factory methods to pass `null` for `versionedPayload`:
```java
public static NodeResponse ok(String requestId) {
    return new NodeResponse(requestId, ResponseStatus.OK, null, null, null, null, null, null);
}

public static NodeResponse okWithValue(String requestId, String value) {
    return new NodeResponse(requestId, ResponseStatus.OK, null, null, null, value, null, null);
}

public static NodeResponse okWithPayload(String requestId, Map<String, String> payload) {
    return new NodeResponse(requestId, ResponseStatus.OK, null, null, null, null, payload, null);
}

public static NodeResponse error(String requestId, ErrorCode errorCode, String message) {
    return new NodeResponse(requestId, ResponseStatus.ERROR, errorCode, message, null, null, null, null);
}

public static NodeResponse notLeader(String requestId, String leaderNodeId) {
    return new NodeResponse(requestId, ResponseStatus.ERROR, ErrorCode.NOT_LEADER,
            "Request must be sent to leader", leaderNodeId, null, null, null);
}
```

Add a new factory for multi-leader NOT_LEADER_FOR_WRITE:
```java
public static NodeResponse notLeaderForWrite(String requestId, String leaderNodeId) {
    return new NodeResponse(requestId, ResponseStatus.ERROR, ErrorCode.NOT_LEADER_FOR_WRITE,
            "This follower does not accept writes", leaderNodeId, null, null, null);
}
```

Add a factory for versioned payloads:
```java
public static NodeResponse okWithVersionedPayload(String requestId, Map<String, Map<String, Object>> vPayload) {
    return new NodeResponse(requestId, ResponseStatus.OK, null, null, null, null, null, vPayload);
}
```

- [ ] **Step 3: Verify compilation — fix any callers**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -30`

Fix any remaining compilation errors from old `ReplicationEvent` constructor calls in `DefaultReplicationCoordinator`. The old 5-arg constructor should still work via the backwards-compatible constructor we added.

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: extend ReplicationEvent with version/sourceNodeId, add Version record"
```

---

## Task 5: Extend JsonLineCodec for Multi-Leader Fields

**Files:**
- Modify: `src/main/java/org/example/node/network/JsonLineCodec.java`

- [ ] **Step 1: Update toReplicationEvent to parse version and sourceNodeId**

In `JsonLineCodec.toReplicationEvent()`, add parsing of `sourceNodeId` and `version`:

```java
public ProtocolMessages.ReplicationEvent toReplicationEvent(JsonNode root) {
    String operationId = readText(root, "operationId");
    String originNodeId = readText(root, "originNodeId");
    String sourceNodeId = readText(root, "sourceNodeId");
    String rawOperationType = readText(root, "operationType");
    OperationType operationType = rawOperationType == null ? null : OperationType.valueOf(rawOperationType);
    String key = readText(root, "key");
    String value = readText(root, "value");
    ProtocolMessages.Version version = parseVersion(root.get("version"));
    return new ProtocolMessages.ReplicationEvent(operationId, originNodeId, sourceNodeId, operationType, key, value, version);
}
```

Add a helper to parse `Version`:

```java
private ProtocolMessages.Version parseVersion(JsonNode versionNode) {
    if (versionNode == null || versionNode.isNull() || !versionNode.isObject()) {
        return null;
    }
    long lamport = versionNode.has("lamport") ? versionNode.get("lamport").asLong(0) : 0;
    String nodeId = readText(versionNode, "nodeId");
    return new ProtocolMessages.Version(lamport, nodeId);
}
```

- [ ] **Step 2: Update parseClusterConfig for new fields**

In `parseClusterConfig()`, add at the end before the return:

```java
String rawMode = readText(clusterConfigNode, "mode");
ProtocolConstants.ClusterMode clusterMode = null;
if (rawMode != null && !rawMode.isBlank()) {
    try { clusterMode = ProtocolConstants.ClusterMode.valueOf(rawMode); } catch (Exception ignored) {}
}

String rawTopology = readText(clusterConfigNode, "topology");
ProtocolConstants.Topology topology = null;
if (rawTopology != null && !rawTopology.isBlank()) {
    try { topology = ProtocolConstants.Topology.valueOf(rawTopology); } catch (Exception ignored) {}
}

String starCenterId = readText(clusterConfigNode, "starCenterId");

Set<String> leaderNodeIds = parseStringSet(clusterConfigNode.get("leaderNodeIds"));

return new ClusterConfig(
        replicationMode, replicationFactor, semiSyncAcks,
        replicationDelayMinMs, replicationDelayMaxMs,
        clusterMode, topology, starCenterId, leaderNodeIds
);
```

Add helper:

```java
private Set<String> parseStringSet(JsonNode node) {
    if (node == null || node.isNull() || !node.isArray()) {
        return Set.of();
    }
    Set<String> result = new java.util.HashSet<>();
    for (JsonNode element : node) {
        if (element.isTextual()) {
            result.add(element.asText());
        }
    }
    return result;
}
```

Add import: `import java.util.Set;`

- [ ] **Step 3: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -10`

Expected: BUILD SUCCESSFUL

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: extend JsonLineCodec for version, topology, mode parsing"
```

---

## Task 6: Extend ProtocolValidator for Multi-Leader

**Files:**
- Modify: `src/main/java/org/example/protocol/ProtocolValidator.java`

- [ ] **Step 1: Update validateClusterUpdate for multi-mode**

The current validation requires `leaderNodeId` to be in members. For multi-mode, the `leaderNodeId` field in `ClusterUpdate` is kept for backward-compat (single mode). Relax the validation:

In `validateClusterUpdate()`, replace the leader check:

```java
// In single mode, leaderNodeId must exist. In multi mode, it can be any leader from the set.
ClusterConfig config = update.clusterConfig();
if (config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI) {
    // In multi mode, leaderNodeId in ClusterUpdate is optional / compat
    // but members must not be empty
    if (update.members() == null || update.members().isEmpty()) {
        return invalid("members must contain at least one node");
    }
} else {
    if (isBlank(update.leaderNodeId())) {
        return invalid("leaderNodeId is required");
    }
    if (update.members() == null || update.members().isEmpty()) {
        return invalid("members must contain at least one node");
    }
    if (!update.members().containsKey(update.leaderNodeId())) {
        return invalid("leaderNodeId must be present in members");
    }
}
```

- [ ] **Step 2: Add validateMultiLeaderConfig helper**

```java
public static Optional<ValidationError> validateMultiLeaderConfig(ClusterConfig config, int clusterSize) {
    if (config.mode() != ProtocolConstants.ClusterMode.MULTI) {
        return Optional.empty();
    }
    if (config.leaderNodeIds() == null || config.leaderNodeIds().isEmpty()) {
        return invalid("leaderNodeIds must be set in multi mode");
    }
    if (config.topology() == null) {
        return invalid("topology must be set in multi mode");
    }
    if (config.topology() == ProtocolConstants.Topology.STAR) {
        if (isBlank(config.starCenterId())) {
            return invalid("starCenterId is required for star topology");
        }
    }
    return Optional.empty();
}
```

Call this from `validateClusterConfig()` at the end, before the final `return Optional.empty()`:

```java
if (config.mode() == ProtocolConstants.ClusterMode.MULTI) {
    Optional<ValidationError> multiError = validateMultiLeaderConfig(config, clusterSize);
    if (multiError.isPresent()) {
        return multiError;
    }
}
```

- [ ] **Step 3: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -10`

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: extend ProtocolValidator for multi-leader config validation"
```

---

## Task 7: TopologyRouter

**Files:**
- Create: `src/main/java/org/example/replication/TopologyRouter.java`

- [ ] **Step 1: Create TopologyRouter**

This class determines which nodes to send a REPL_PUT to, given the current topology and membership.

```java
package org.example.replication;

import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants.Topology;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class TopologyRouter {

    /**
     * Returns the list of nodeIds to send a REPL_PUT to.
     *
     * @param clusterState  current cluster state
     * @param localNodeId   this node's ID
     * @param sourceNodeId  the node that sent us this message (null if we originated it)
     * @param isOrigin      true if this node originated the write (local PUT)
     */
    public List<String> getReplicationTargets(
            ClusterState clusterState,
            String localNodeId,
            String sourceNodeId,
            boolean isOrigin
    ) {
        ClusterConfig config = clusterState.getClusterConfig();
        if (config == null) return Collections.emptyList();

        Topology topology = config.topology();
        if (topology == null) topology = Topology.MESH;

        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();

        return switch (topology) {
            case MESH -> meshTargets(members, localNodeId, isOrigin);
            case RING -> ringTargets(members, localNodeId);
            case STAR -> starTargets(members, localNodeId, config.starCenterId(), isOrigin);
        };
    }

    // --- MESH: origin sends to ALL others; non-origin does NOT forward ---
    private List<String> meshTargets(Map<String, NodeEndpoint> members, String localNodeId, boolean isOrigin) {
        if (!isOrigin) {
            return Collections.emptyList(); // leader already sent to everyone
        }
        List<String> targets = new ArrayList<>();
        for (String nodeId : members.keySet()) {
            if (!nodeId.equals(localNodeId)) {
                targets.add(nodeId);
            }
        }
        return targets;
    }

    // --- RING: forward to next node in sorted ring ---
    private List<String> ringTargets(Map<String, NodeEndpoint> members, String localNodeId) {
        List<String> sorted = new ArrayList<>(members.keySet());
        Collections.sort(sorted);
        if (sorted.size() <= 1) return Collections.emptyList();

        int myIndex = sorted.indexOf(localNodeId);
        if (myIndex < 0) return Collections.emptyList();

        int nextIndex = (myIndex + 1) % sorted.size();
        return List.of(sorted.get(nextIndex));
    }

    // --- STAR: non-center sends to center; center sends to all others ---
    private List<String> starTargets(
            Map<String, NodeEndpoint> members,
            String localNodeId,
            String starCenterId,
            boolean isOrigin
    ) {
        if (starCenterId == null || starCenterId.isBlank()) {
            return Collections.emptyList();
        }

        boolean isCenter = localNodeId.equals(starCenterId);
        if (isCenter) {
            // Center sends to all others
            List<String> targets = new ArrayList<>();
            for (String nodeId : members.keySet()) {
                if (!nodeId.equals(localNodeId)) {
                    targets.add(nodeId);
                }
            }
            return targets;
        } else {
            // Non-center sends only to center
            if (members.containsKey(starCenterId)) {
                return List.of(starCenterId);
            }
            return Collections.emptyList();
        }
    }
}
```

- [ ] **Step 2: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -5`

- [ ] **Step 3: Commit**

```bash
git add src/main/java/org/example/replication/TopologyRouter.java
git commit -m "feat: add TopologyRouter for mesh/ring/star topologies"
```

---

## Task 8: MultiLeaderReplicationCoordinator

**Files:**
- Create: `src/main/java/org/example/replication/MultiLeaderReplicationCoordinator.java`
- Modify: `src/main/java/org/example/replication/ReplicationRpcClient.java`

- [ ] **Step 1: Extend ReplicationRpcClient**

Add a method `sendMultiLeaderReplicationPut()` that includes `version` and `sourceNodeId`:

```java
public boolean sendMultiLeaderReplicationPut(
        NodeEndpoint target,
        ProtocolMessages.ReplicationEvent event,
        String sourceNodeId
) {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("requestId", event.operationId());
    payload.put("type", MessageType.REPL_PUT.name());
    payload.put("operationId", event.operationId());
    payload.put("originNodeId", event.originNodeId());
    payload.put("sourceNodeId", sourceNodeId);
    payload.put("operationType", event.operationType().name());
    payload.put("key", event.key());
    payload.put("value", event.value());
    if (event.version() != null) {
        Map<String, Object> version = new LinkedHashMap<>();
        version.put("lamport", event.version().lamport());
        version.put("nodeId", event.version().nodeId());
        payload.put("version", version);
    }

    try {
        ProtocolMessages.NodeResponse response = exchange(target, payload);
        return response.status() == ResponseStatus.OK;
    } catch (IOException e) {
        return false;
    }
}
```

Make the `exchange` method package-private (or keep private but change signature) — actually it's already private. Simply duplicate the method or refactor. Simplest: the existing `exchange` method already works for any payload Map, so just use it.

- [ ] **Step 2: Create MultiLeaderReplicationCoordinator**

```java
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

        String operationId = UUID.randomUUID().toString();
        ProtocolMessages.ReplicationEvent event = new ProtocolMessages.ReplicationEvent(
                operationId, nodeId, nodeId, OperationType.PUT,
                request.key(), request.value(), version
        );

        // Replicate async per topology (best effort)
        List<String> targets = topologyRouter.getReplicationTargets(clusterState, nodeId, null, true);
        replicateAsync(event, targets);

        return ProtocolMessages.NodeResponse.ok(request.requestId());
    }

    /**
     * Handle incoming REPL_PUT from another node.
     * Apply LWW, update lamport, forward per topology if needed.
     * Returns true if the operation was new (not a duplicate).
     */
    public boolean handleReplicationEvent(ProtocolMessages.ReplicationEvent event) {
        if (event.version() == null) return false;

        // Update local lamport clock
        lamportClock.update(event.version().lamport());

        // Apply with LWW
        VersionedValue incoming = new VersionedValue(
                event.value(), event.version().lamport(), event.version().nodeId()
        );
        versionedStore.putIfNewer(event.key(), incoming);

        // Forward per topology (not origin, so isOrigin=false)
        List<String> targets = topologyRouter.getReplicationTargets(
                clusterState, nodeId, event.sourceNodeId(), false
        );

        if (!targets.isEmpty()) {
            // Update sourceNodeId to this node for forwarding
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
        int delay = min == max ? min : java.util.concurrent.ThreadLocalRandom.current().nextInt(min, max + 1);
        if (delay <= 0) return;
        try { Thread.sleep(delay); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
```

- [ ] **Step 3: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -10`

- [ ] **Step 4: Commit**

```bash
git add -A && git commit -m "feat: add MultiLeaderReplicationCoordinator with topology-based replication"
```

---

## Task 9: Update NodeRequestHandler for Multi-Leader Mode

**Files:**
- Modify: `src/main/java/org/example/node/NodeRequestHandler.java`
- Modify: `src/main/java/org/example/node/NodeApp.java`

- [ ] **Step 1: Add multi-leader fields to NodeRequestHandler**

Add fields:
```java
private final VersionedKeyValueStore versionedStore; // null if not available
private final MultiLeaderReplicationCoordinator multiLeaderCoordinator; // null in single mode, set later
```

Update constructor to accept these (or set them via setter after construction — easier for backward compat):

Add a setter:
```java
private MultiLeaderReplicationCoordinator multiLeaderCoordinator;
private VersionedKeyValueStore versionedStore;

public void setMultiLeaderCoordinator(MultiLeaderReplicationCoordinator coordinator) {
    this.multiLeaderCoordinator = coordinator;
}

public void setVersionedStore(VersionedKeyValueStore store) {
    this.versionedStore = store;
}
```

- [ ] **Step 2: Update handlePut for multi-mode**

Replace `handlePut()`:

```java
private ProtocolMessages.NodeResponse handlePut(ProtocolMessages.ClientRequest request) {
    ClusterConfig config = clusterState.getClusterConfig();
    boolean isMulti = config != null
            && config.mode() == ProtocolConstants.ClusterMode.MULTI;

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
                ErrorCode.INVALID_CONFIG, "Multi-leader coordinator not initialized");
    }

    return multiLeaderCoordinator.handleClientPut(request);
}
```

Add import: `import java.util.Set;` and `import org.example.protocol.ClusterConfig;` and `import org.example.protocol.ProtocolConstants;`

- [ ] **Step 3: Update handleReplicationEvent for multi-mode**

Replace `handleReplicationEvent()`:

```java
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

    ClusterConfig config = clusterState.getClusterConfig();
    boolean isMulti = config != null
            && config.mode() == ProtocolConstants.ClusterMode.MULTI;

    if (isMulti && multiLeaderCoordinator != null && event.version() != null) {
        multiLeaderCoordinator.handleReplicationEvent(event);
        return ProtocolMessages.NodeResponse.ok(requestId);
    }

    // Single-leader mode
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
```

- [ ] **Step 4: Update handleClientRequest for versioned GET and DUMP in multi mode**

In `handleClientRequest()`, update the GET and DUMP cases to return version info when in multi mode:

```java
if (type == MessageType.CLIENT_GET) {
    if (isMultiMode() && versionedStore != null) {
        VersionedValue vv = versionedStore.getVersioned(request.key());
        if (vv == null) {
            return ProtocolMessages.NodeResponse.okWithValue(request.requestId(), null);
        }
        // Return value with version info in the value field for simplicity
        String valueWithVersion = vv.value();
        // Also embed version in response for getAll
        Map<String, Map<String, Object>> vPayload = new java.util.LinkedHashMap<>();
        Map<String, Object> entry = new java.util.LinkedHashMap<>();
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
    if (isMultiMode() && versionedStore != null) {
        Map<String, VersionedValue> data = versionedStore.dumpVersioned();
        Map<String, String> plainPayload = new java.util.HashMap<>();
        Map<String, Map<String, Object>> vPayload = new java.util.LinkedHashMap<>();
        for (var e : data.entrySet()) {
            plainPayload.put(e.getKey(), e.getValue().value());
            Map<String, Object> entry = new java.util.LinkedHashMap<>();
            entry.put("value", e.getValue().value());
            entry.put("lamport", e.getValue().lamport());
            entry.put("nodeId", e.getValue().nodeId());
            vPayload.put(e.getKey(), entry);
        }
        return new ProtocolMessages.NodeResponse(request.requestId(),
                ProtocolConstants.ResponseStatus.OK, null, null, null,
                null, Map.copyOf(plainPayload), vPayload);
    }
    return ProtocolMessages.NodeResponse.okWithPayload(request.requestId(), keyValueStore.dump());
}
```

Add helper:
```java
private boolean isMultiMode() {
    ClusterConfig config = clusterState.getClusterConfig();
    return config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI;
}
```

Add imports: `import org.example.node.storage.VersionedValue;` and `import org.example.node.storage.VersionedKeyValueStore;`

- [ ] **Step 5: Update NodeApp to create multi-leader components**

In `NodeApp.run()`, create `VersionedKeyValueStore`, `LamportClock`, and `MultiLeaderReplicationCoordinator`:

```java
VersionedKeyValueStore versionedKeyValueStore = new VersionedKeyValueStore();
LamportClock lamportClock = new LamportClock();

// Use versionedKeyValueStore as both the KeyValueStore (single-mode compat) and versioned store
DefaultReplicationCoordinator replicationCoordinator = new DefaultReplicationCoordinator(
        config.nodeId(), clusterState, versionedKeyValueStore, codec
);

MultiLeaderReplicationCoordinator multiLeaderCoordinator = new MultiLeaderReplicationCoordinator(
        config.nodeId(), clusterState, versionedKeyValueStore, lamportClock, codec
);

NodeRequestHandler requestHandler = new NodeRequestHandler(
        config.nodeId(), clusterState, versionedKeyValueStore, replicationCoordinator
);
requestHandler.setMultiLeaderCoordinator(multiLeaderCoordinator);
requestHandler.setVersionedStore(versionedKeyValueStore);
```

Update shutdown hook:
```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    tcpServer.stop();
    replicationCoordinator.shutdown();
    multiLeaderCoordinator.shutdown();
}));
```

Add imports for `LamportClock`, `VersionedKeyValueStore`, `MultiLeaderReplicationCoordinator`.

- [ ] **Step 6: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -20`

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat: integrate multi-leader mode into NodeRequestHandler and NodeApp"
```

---

## Task 10: Extend CLI for Multi-Leader Commands

**Files:**
- Modify: `src/main/java/org/example/cli/CliApp.java`

- [ ] **Step 1: Add setMode command**

In the `executeCommand` switch, add:

```java
case "setmode":
    setMode(tokens);
    return true;
```

Implementation:

```java
private void setMode(List<String> tokens) {
    if (tokens.size() != 2) {
        System.out.println("Usage: setMode single|multi");
        return;
    }
    String rawMode = tokens.get(1).toUpperCase();
    ProtocolConstants.ClusterMode mode;
    try {
        mode = ProtocolConstants.ClusterMode.valueOf(rawMode);
    } catch (IllegalArgumentException e) {
        System.out.println("Unknown mode: " + tokens.get(1) + ". Use single or multi.");
        return;
    }

    ClusterConfig current = clusterState.getClusterConfig();
    ClusterConfig updated = current.withMode(mode);

    // In multi mode, auto-assign first 4 nodes as leaders if not set
    if (mode == ProtocolConstants.ClusterMode.MULTI && updated.leaderNodeIds().isEmpty()) {
        List<String> allNodes = new ArrayList<>(clusterState.getMembersSnapshot().keySet());
        Collections.sort(allNodes);
        Set<String> leaders = new java.util.LinkedHashSet<>();
        for (int i = 0; i < Math.min(4, allNodes.size()); i++) {
            leaders.add(allNodes.get(i));
        }
        updated = updated.withLeaderNodeIds(leaders);
        if (updated.topology() == null) {
            updated = updated.withTopology(ProtocolConstants.Topology.MESH);
        }
    }

    clusterState.setClusterConfig(updated);
    broadcastClusterUpdate();
    System.out.println("Mode set to: " + mode);
    if (mode == ProtocolConstants.ClusterMode.MULTI) {
        System.out.println("Leaders: " + updated.leaderNodeIds());
    }
}
```

Add imports: `import java.util.Collections;`, `import java.util.Set;`, `import org.example.protocol.ProtocolConstants;`

- [ ] **Step 2: Add setTopology command**

```java
case "settopology":
    setTopology(tokens);
    return true;
```

```java
private void setTopology(List<String> tokens) {
    if (tokens.size() != 2) {
        System.out.println("Usage: setTopology mesh|ring|star");
        return;
    }
    String rawTopology = tokens.get(1).toUpperCase();
    ProtocolConstants.Topology topology;
    try {
        topology = ProtocolConstants.Topology.valueOf(rawTopology);
    } catch (IllegalArgumentException e) {
        System.out.println("Unknown topology: " + tokens.get(1));
        return;
    }

    ClusterConfig current = clusterState.getClusterConfig();
    clusterState.setClusterConfig(current.withTopology(topology));
    broadcastClusterUpdate();
    System.out.println("Topology set to: " + topology);
}
```

- [ ] **Step 3: Add setStarCenter command**

```java
case "setstarcenter":
    setStarCenter(tokens);
    return true;
```

```java
private void setStarCenter(List<String> tokens) {
    if (tokens.size() != 2) {
        System.out.println("Usage: setStarCenter <nodeId>");
        return;
    }
    String centerId = tokens.get(1);
    if (!clusterState.hasNode(centerId)) {
        System.out.println("Unknown node: " + centerId);
        return;
    }
    ClusterConfig current = clusterState.getClusterConfig();
    clusterState.setClusterConfig(current.withStarCenter(centerId));
    broadcastClusterUpdate();
    System.out.println("Star center set to: " + centerId);
}
```

- [ ] **Step 4: Add getAll command**

```java
case "getall":
    getAll(tokens);
    return true;
```

```java
private void getAll(List<String> tokens) {
    if (tokens.size() < 2) {
        System.out.println("Usage: getAll <key>");
        return;
    }
    String key = tokens.get(1);
    Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
    if (members.isEmpty()) {
        System.out.println("No nodes in cluster.");
        return;
    }

    System.out.println("getAll key=" + key + ":");
    for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
        NodeEndpoint endpoint = entry.getValue();
        try {
            ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
                    UUID.randomUUID().toString(), "cli", MessageType.CLIENT_GET, key, null
            );
            ProtocolMessages.NodeResponse response = nodeClient.sendClientRequest(endpoint, request);
            if (response.versionedPayload() != null && response.versionedPayload().containsKey(key)) {
                Map<String, Object> vInfo = response.versionedPayload().get(key);
                System.out.printf("  %s: value=%s lamport=%s nodeId=%s%n",
                        entry.getKey(), vInfo.get("value"), vInfo.get("lamport"), vInfo.get("nodeId"));
            } else {
                System.out.printf("  %s: value=%s%n", entry.getKey(),
                        response.value() != null ? response.value() : "<null>");
            }
        } catch (IOException e) {
            System.out.printf("  %s: ERROR %s%n", entry.getKey(), e.getMessage());
        }
    }
}
```

- [ ] **Step 5: Add clusterDump command**

```java
case "clusterdump":
    clusterDump();
    return true;
```

```java
private void clusterDump() {
    Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
    if (members.isEmpty()) {
        System.out.println("No nodes in cluster.");
        return;
    }

    System.out.println("clusterDump:");
    for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
        NodeEndpoint endpoint = entry.getValue();
        try {
            ProtocolMessages.ClientRequest request = ProtocolMessages.ClientRequest.dump(
                    UUID.randomUUID().toString(), "cli"
            );
            ProtocolMessages.NodeResponse response = nodeClient.sendClientRequest(endpoint, request);
            System.out.printf("  %s:", entry.getKey());
            if (response.versionedPayload() != null && !response.versionedPayload().isEmpty()) {
                for (var kv : response.versionedPayload().entrySet()) {
                    System.out.printf(" %s=%s(L:%s,N:%s)",
                            kv.getKey(), kv.getValue().get("value"),
                            kv.getValue().get("lamport"), kv.getValue().get("nodeId"));
                }
            } else if (response.payload() != null && !response.payload().isEmpty()) {
                System.out.print(" " + response.payload());
            } else {
                System.out.print(" <empty>");
            }
            System.out.println();
        } catch (IOException e) {
            System.out.printf("  %s: ERROR %s%n", entry.getKey(), e.getMessage());
        }
    }
}
```

- [ ] **Step 6: Update broadcastClusterUpdate for multi-mode**

The existing `broadcastClusterUpdate` creates a `ClusterUpdate` with `leaderNodeId`. For multi mode, set it to the first leader or keep existing:

```java
private void broadcastClusterUpdate() {
    Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
    if (members.isEmpty()) return;

    ClusterConfig config = clusterState.getClusterConfig();
    String leaderNodeId = clusterState.getLeaderNodeId();
    // In multi mode, leaderNodeId is the first from the set (for compat)
    if (config.mode() == ProtocolConstants.ClusterMode.MULTI && config.leaderNodeIds() != null
            && !config.leaderNodeIds().isEmpty()) {
        leaderNodeId = config.leaderNodeIds().iterator().next();
    }
    if (leaderNodeId == null && !members.isEmpty()) {
        leaderNodeId = members.keySet().iterator().next();
    }

    ProtocolMessages.ClusterUpdate update = new ProtocolMessages.ClusterUpdate(leaderNodeId, members, config);

    // Skip validation for multi mode since leaderNodeId may not match single-leader rules
    if (config.mode() != ProtocolConstants.ClusterMode.MULTI) {
        Optional<ValidationError> validationError = ProtocolValidator.validateClusterUpdate(update);
        if (validationError.isPresent()) {
            System.out.println("CLUSTER_UPDATE validation error: " + validationError.get().message());
            return;
        }
    }

    for (NodeEndpoint endpoint : members.values()) {
        String requestId = UUID.randomUUID().toString();
        try {
            ProtocolMessages.NodeResponse response = nodeClient.sendClusterUpdate(endpoint, requestId, update);
            if (response.status() != ResponseStatus.OK) {
                System.out.printf("CLUSTER_UPDATE failed for %s: %s %s%n",
                        endpoint.nodeId(), response.errorCode(), response.errorMessage());
            }
        } catch (IOException e) {
            System.out.printf("CLUSTER_UPDATE delivery failed for %s: %s%n", endpoint.nodeId(), e.getMessage());
        }
    }
}
```

- [ ] **Step 7: Update listNodes for multi mode**

Show leader/follower roles in multi mode:

```java
private void listNodes() {
    Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
    if (members.isEmpty()) {
        System.out.println("No nodes in cluster.");
        return;
    }
    ClusterConfig config = clusterState.getClusterConfig();
    String leaderNodeId = clusterState.getLeaderNodeId();
    boolean isMulti = config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI;
    Set<String> multiLeaders = isMulti && config.leaderNodeIds() != null ? config.leaderNodeIds() : Set.of();

    System.out.println("Cluster nodes:");
    for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
        NodeEndpoint endpoint = entry.getValue();
        String mark = "";
        if (isMulti) {
            mark = multiLeaders.contains(entry.getKey()) ? " [leader]" : " [follower]";
        } else {
            mark = entry.getKey().equals(leaderNodeId) ? " [leader]" : "";
        }
        System.out.printf("- %s %s:%d%s%n", endpoint.nodeId(), endpoint.host(), endpoint.port(), mark);
    }

    if (isMulti) {
        System.out.println("Mode: MULTI, Topology: " + config.topology()
                + (config.starCenterId() != null ? ", Star center: " + config.starCenterId() : ""));
    }
}
```

- [ ] **Step 8: Update printHelp**

Add the new commands to the help output:

```java
System.out.println("  setMode single|multi");
System.out.println("  setTopology mesh|ring|star");
System.out.println("  setStarCenter <nodeId>");
System.out.println("  getAll <key>");
System.out.println("  clusterDump");
```

- [ ] **Step 9: Fix existing config mutation methods for new ClusterConfig fields**

The methods `setReplication()`, `setRf()`, `setSemiSyncAcks()`, `setReplicationDelay()` create `new ClusterConfig(...)` with 5 args. They need to preserve the new fields. Simplest approach: use the `with*` methods or pass through all fields. Example for `setReplicationDelay()`:

```java
ClusterConfig current = clusterState.getClusterConfig();
ClusterConfig updated = current.withDelays(min, max);
```

Do the same pattern for others — add `withReplicationMode()`, `withRf()`, `withSemiSyncAcks()` convenience methods to `ClusterConfig`, or just create the full constructor call with all fields.

Add to `ClusterConfig`:
```java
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
```

- [ ] **Step 10: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -20`

- [ ] **Step 11: Commit**

```bash
git add -A && git commit -m "feat: add CLI commands for multi-leader mode (setMode, setTopology, setStarCenter, getAll, clusterDump)"
```

---

## Task 11: Extend CliNodeClient for Versioned Responses

**Files:**
- Modify: `src/main/java/org/example/node/network/JsonLineCodec.java`

- [ ] **Step 1: Update parseNodeResponse to handle versionedPayload**

The `parseNodeResponse` uses Jackson's `objectMapper.readValue()` which auto-deserializes. The `versionedPayload` field is `Map<String, Map<String, Object>>` which Jackson handles natively. Just verify it works by checking the NodeResponse record now has the field.

If Jackson can't auto-deserialize the 8-arg record, add `@JsonIgnoreProperties(ignoreUnknown = true)` or use a custom deserializer. The simplest fix: since `NodeResponse` is a record, Jackson should handle extra/missing fields if we add:

In `JsonLineCodec`, update `parseNodeResponse()`:

```java
public ProtocolMessages.NodeResponse parseNodeResponse(String line) {
    try {
        JsonNode root = parseTree(line);
        String requestId = readText(root, "requestId");
        String rawStatus = readText(root, "status");
        ProtocolConstants.ResponseStatus status = rawStatus != null ?
                ProtocolConstants.ResponseStatus.valueOf(rawStatus) : null;
        String rawErrorCode = readText(root, "errorCode");
        ProtocolConstants.ErrorCode errorCode = null;
        if (rawErrorCode != null && !rawErrorCode.isBlank()) {
            try { errorCode = ProtocolConstants.ErrorCode.valueOf(rawErrorCode); } catch (Exception ignored) {}
        }
        String errorMessage = readText(root, "errorMessage");
        String leaderNodeId = readText(root, "leaderNodeId");
        String value = readText(root, "value");

        Map<String, String> payload = null;
        JsonNode payloadNode = root.get("payload");
        if (payloadNode != null && payloadNode.isObject()) {
            payload = objectMapper.convertValue(payloadNode,
                    new TypeReference<Map<String, String>>() {});
        }

        Map<String, Map<String, Object>> versionedPayload = null;
        JsonNode vpNode = root.get("versionedPayload");
        if (vpNode != null && vpNode.isObject()) {
            versionedPayload = objectMapper.convertValue(vpNode,
                    new TypeReference<Map<String, Map<String, Object>>>() {});
        }

        return new ProtocolMessages.NodeResponse(requestId, status, errorCode, errorMessage,
                leaderNodeId, value, payload, versionedPayload);
    } catch (Exception e) {
        throw new IllegalArgumentException("Malformed node response payload", e);
    }
}
```

- [ ] **Step 2: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -10`

- [ ] **Step 3: Commit**

```bash
git add -A && git commit -m "feat: update JsonLineCodec.parseNodeResponse for versionedPayload"
```

---

## Task 12: Extend BenchmarkRunner for Multi-Leader

**Files:**
- Modify: `src/main/java/org/example/benchmark/BenchmarkRunner.java`

- [ ] **Step 1: Add --mode, --topology, --keySpace, --starCenter args to RuntimeConfig**

Extend `RuntimeConfig` with fields: `ClusterMode mode`, `Topology topology`, `int keySpace`, `String starCenter`.

In `RuntimeConfig.parse()`:
```java
String rawClusterMode = options.getOrDefault("--mode", null);
// note: --mode is already used for replication mode. Rename to --clusterMode for multi-leader.
String rawClusterMode2 = options.get("--clusterMode");
ProtocolConstants.ClusterMode clusterMode = ProtocolConstants.ClusterMode.SINGLE;
if (rawClusterMode2 != null) {
    try { clusterMode = ProtocolConstants.ClusterMode.valueOf(rawClusterMode2.toUpperCase()); }
    catch (Exception ignored) {}
}
String rawTopology = options.get("--topology");
ProtocolConstants.Topology topology = ProtocolConstants.Topology.MESH;
if (rawTopology != null) {
    try { topology = ProtocolConstants.Topology.valueOf(rawTopology.toUpperCase()); }
    catch (Exception ignored) {}
}
int keySpace = parseInt(options.getOrDefault("--keySpace", "10000"), 10000);
String starCenter = options.get("--starCenter");
```

- [ ] **Step 2: Update cluster config creation in runSingleBenchmark for multi mode**

If clusterMode == MULTI, create config with leaders (first 4 sorted nodes), topology, etc.

```java
ClusterConfig clusterConfig;
if (clusterMode == ProtocolConstants.ClusterMode.MULTI) {
    List<String> sortedNodes = new ArrayList<>(nodes.keySet());
    Collections.sort(sortedNodes);
    Set<String> leaders = new LinkedHashSet<>();
    for (int i = 0; i < Math.min(4, sortedNodes.size()); i++) {
        leaders.add(sortedNodes.get(i));
    }
    String star = starCenter != null ? starCenter : sortedNodes.get(0);
    clusterConfig = new ClusterConfig(
            benchmarkConfig.replicationMode(), benchmarkConfig.replicationFactor(),
            benchmarkConfig.semiSyncAcks(), 0, 0,
            ProtocolConstants.ClusterMode.MULTI, topology, star, leaders
    );
} else {
    clusterConfig = new ClusterConfig(
            benchmarkConfig.replicationMode(), benchmarkConfig.replicationFactor(),
            benchmarkConfig.semiSyncAcks(), 0, 0,
            ProtocolConstants.ClusterMode.SINGLE, ProtocolConstants.Topology.MESH, null, Set.of()
    );
}
```

- [ ] **Step 3: Update executeWorkload to use keySpace and distribute PUTs across leaders in multi mode**

In the workload loop, when in multi mode, PUTs should go to random leaders:

```java
// For multi mode: get leader endpoints
List<NodeEndpoint> leaderEndpoints = new ArrayList<>();
if (clusterMode == MULTI) {
    for (String lid : leaders) {
        NodeEndpoint ep = nodes.get(lid);
        if (ep != null) leaderEndpoints.add(ep);
    }
}

// In the PUT branch:
NodeEndpoint putTarget = clusterMode == MULTI && !leaderEndpoints.isEmpty()
        ? leaderEndpoints.get(random.nextInt(leaderEndpoints.size()))
        : leader;

// Use keySpace:
String key = "bench-key-" + random.nextInt(Math.max(1, keySpace));
```

- [ ] **Step 4: Add convergence time measurement**

After the workload completes, measure convergence:

```java
private long measureConvergenceTimeMs(Map<String, NodeEndpoint> nodes, String testKey) {
    long start = System.currentTimeMillis();
    long timeout = 30_000;
    while (System.currentTimeMillis() - start < timeout) {
        Set<String> values = new java.util.HashSet<>();
        for (NodeEndpoint ep : nodes.values()) {
            try {
                ProtocolMessages.ClientRequest req = ProtocolMessages.ClientRequest.get(
                        UUID.randomUUID().toString(), "benchmark", testKey);
                ProtocolMessages.NodeResponse resp = nodeClient.sendClientRequest(ep, req);
                values.add(resp.value());
            } catch (IOException ignored) {
                values.add("<error>");
            }
        }
        if (values.size() <= 1) {
            return System.currentTimeMillis() - start;
        }
        try { Thread.sleep(50); } catch (InterruptedException e) { break; }
    }
    return System.currentTimeMillis() - start;
}
```

- [ ] **Step 5: Update CSV header and row to include new fields**

Add `clusterMode`, `topology`, `keySpace`, `convergenceMs` to CSV output.

- [ ] **Step 6: Add required matrix for multi-leader (12 runs from spec)**

Add method `runMultiLeaderMatrix()` with the 12 required runs from sections 14.2 A/B/C.

- [ ] **Step 7: Verify compilation**

Run: `cd /Users/se.chernyshev/single_leader_replication && ./gradlew compileJava 2>&1 | tail -20`

- [ ] **Step 8: Commit**

```bash
git add -A && git commit -m "feat: extend BenchmarkRunner for multi-leader topologies and convergence measurement"
```

---

## Task 13: End-to-End Smoke Test

**Files:** (no new files — manual testing)

- [ ] **Step 1: Build the project**

```bash
cd /Users/se.chernyshev/single_leader_replication && ./gradlew build -x test 2>&1 | tail -10
```

- [ ] **Step 2: Start 10 nodes (ports 8001-8010)**

```bash
for i in $(seq 1 10); do
    java -jar build/libs/*.jar node --nodeId node-$i --port 800$i &
done
```

- [ ] **Step 3: Configure cluster via CLI**

```
addNode node-1 127.0.0.1 8001
addNode node-2 127.0.0.1 8002
... (all 10)
setMode multi
setTopology mesh
```

Verify `listNodes` shows 4 leaders and 6 followers.

- [ ] **Step 4: Test conflict scenario**

```
put x valueA --target node-1
put x valueB --target node-2
# wait 1 second
getAll x
```

Verify all nodes converge to the same value.

- [ ] **Step 5: Test follower rejection**

```
put y test --target node-5
```

Verify: ERROR NOT_LEADER_FOR_WRITE response.

- [ ] **Step 6: Test topologies**

```
setTopology ring
put z ringtest --target node-1
getAll z

setTopology star
setStarCenter node-3
put w startest --target node-1
getAll w
```

- [ ] **Step 7: Test single-leader mode still works**

```
setMode single
setLeader node-1
put a single-test
get a --target node-2
```

- [ ] **Step 8: Commit any fixes discovered during testing**

```bash
git add -A && git commit -m "fix: fixes from end-to-end smoke testing"
```

---

## Task 14: Create demo-scenario.md

**Files:**
- Create: `demo-scenario.md`

- [ ] **Step 1: Write demo-scenario.md**

Write the 5 required scenarios with exact CLI commands:

1. Conflict on one key (two concurrent PUTs, show divergence via getAll, then convergence)
2. Replication lag + stale read (setReplicationDelayMs, PUT, immediate GET on follower shows stale, wait, GET shows updated)
3. Mesh vs Ring (same PUT, compare getAll timing)
4. Star bottleneck / SPOF (stop star center, show replication breaks)
5. Ring breaks without removeNode (stop a node, show ring stops delivering past it)

- [ ] **Step 2: Commit**

```bash
git add demo-scenario.md && git commit -m "docs: add demo-scenario.md with 5 required scenarios"
```

---

## Task 15: Run Benchmarks, Create report.md

**Files:**
- Create: `report.md`
- Create: `benchmarks/results.csv`

- [ ] **Step 1: Run the 12 required benchmark progs**

Using the benchmark runner with the extended args.

- [ ] **Step 2: Write report.md**

Include:
- Table of all 12 runs
- 4+ graphs (can be ASCII or reference images)
- Explanations per spec section 14.3

- [ ] **Step 3: Commit**

```bash
git add report.md benchmarks/ && git commit -m "docs: add benchmark results and report"
```

---

## Corner Cases Checklist

These are the key corner cases to verify are handled:

1. **Follower receives PUT in multi mode** → `NOT_LEADER_FOR_WRITE` with `leaderNodeId` hint
2. **Equal lamport timestamps** → tie-break by `nodeId` (lexicographic comparison in `VersionedValue.isNewerThan`)
3. **Duplicate operationId** → `registerAndCheckDuplicate` prevents re-application AND re-forwarding
4. **Ring message loops** → deduplication by `operationId` stops infinite circulation
5. **Star center down** → non-center nodes send to center, get IO error, replication fails (visible in demo)
6. **Ring node down without removeNode** → next hop is dead, forwarding stops (visible in demo)
7. **setMode single after multi** → falls back to single-leader behavior, `isMultiMode()` returns false
8. **Concurrent CAS in VersionedKeyValueStore.putIfNewer** → retry loop handles lost CAS
9. **LamportClock.update CAS contention** → retry loop with compareAndSet
10. **CLUSTER_UPDATE in multi mode** → topology/leaders propagated to all nodes via config
11. **Version in REPL_PUT is preserved through forwarding** → `handleReplicationEvent` keeps original version, doesn't create new one
12. **Replication delay in multi mode** → applied before sending in `MultiLeaderReplicationCoordinator.replicateAsync`
