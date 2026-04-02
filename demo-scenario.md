# Demo Scenarios — Multi-Leader Replication

Step-by-step demonstration scripts for the homework requirements.

```
APP=build/install/single_leader_replication/bin/single_leader_replication
```

---

## Scenario 1 — Conflict on One Key (LWW Convergence)

**Goal:** Show concurrent PUTs of the same key on two different leaders, observe
divergence immediately after, then observe LWW (Last-Write-Wins) convergence once
replication completes.

### Setup — open 11 terminals

**Terminals 1–10: start nodes (ports 9101–9110)**

```bash
$APP node --nodeId node-1  --port 9101
$APP node --nodeId node-2  --port 9102
$APP node --nodeId node-3  --port 9103
$APP node --nodeId node-4  --port 9104
$APP node --nodeId node-5  --port 9105
$APP node --nodeId node-6  --port 9106
$APP node --nodeId node-7  --port 9107
$APP node --nodeId node-8  --port 9108
$APP node --nodeId node-9  --port 9109
$APP node --nodeId node-10 --port 9110
```

**Terminal 11: CLI REPL**

```bash
$APP cli
```

### CLI commands

```text
# Register all nodes
addNode node-1  127.0.0.1 9101
addNode node-2  127.0.0.1 9102
addNode node-3  127.0.0.1 9103
addNode node-4  127.0.0.1 9104
addNode node-5  127.0.0.1 9105
addNode node-6  127.0.0.1 9106
addNode node-7  127.0.0.1 9107
addNode node-8  127.0.0.1 9108
addNode node-9  127.0.0.1 9109
addNode node-10 127.0.0.1 9110

# Switch to multi-leader mode
setMode multi

# Slow down replication so divergence is visible
setReplicationDelayMs 2000 2000

# Write the same key from two different leaders at the same time
put x valueA --target node-1
put x valueB --target node-2

# Immediately read from all nodes — expect divergence
getAll x
```

Wait ~3 seconds for replication to complete, then:

```text
# Expect all nodes to show the same winner
getAll x
```

### Expected output

Immediately after the two PUTs `getAll x` should show different values across nodes:
- Some nodes show `valueA` (received from node-1 first)
- Some nodes show `valueB` (received from node-2 first)
- Some nodes may show no value yet

After waiting, `getAll x` should show the **same value on every node**. The winner
is determined by LWW rules:
1. The write with the **higher Lamport timestamp** wins.
2. If Lamport timestamps are equal, the write from the **higher nodeId** wins
   (e.g. `node-2` beats `node-1`).

### Explanation

Multi-leader replication allows any leader to accept writes simultaneously. When
two leaders write the same key concurrently the cluster temporarily holds
conflicting values (divergence). The conflict-resolution strategy here is
Last-Write-Wins based on Lamport clocks: every node eventually applies the same
winner, reaching convergence.

---

## Scenario 2 — Replication Lag and Stale Read

**Goal:** Show that a follower/replica can return a stale (old or null) value
immediately after a write, and then return the correct value once replication
catches up.

### Setup — same 10-node cluster as Scenario 1 (or restart it)

Start nodes and register them exactly as in Scenario 1, then:

### CLI commands

```text
setMode multi
# Set a large replication delay so lag is clearly observable
setReplicationDelayMs 3000 3000

# Write on node-1
put lagkey hello --target node-1

# Immediately read from node-2 — replication has not arrived yet
get lagkey --target node-2
```

Expected: `null` or no value (stale read).

Wait ~4 seconds, then:

```text
# Replication should have completed by now
get lagkey --target node-2
get lagkey --target node-5
```

Expected: `hello` on both nodes.

### Expected output

```
> get lagkey --target node-2
null                          ← stale read, replication in flight

# (after waiting ~4 s)

> get lagkey --target node-2
hello                         ← value arrived

> get lagkey --target node-5
hello
```

### Explanation

Asynchronous (or delayed) replication means a write is acknowledged to the client
before all replicas have applied it. A client reading from a replica that has not
yet received the update sees a stale (possibly null) value. This is the
read-your-writes / monotonic-read problem in eventually-consistent systems. After
the replication delay elapses the replicas converge and all reads return the
correct value.

---

## Scenario 3 — Mesh vs Ring Topology (Convergence Speed)

**Goal:** Demonstrate that a mesh topology converges faster than a ring topology
because in a mesh every node receives the write directly, whereas in a ring the
write must travel hop-by-hop.

### Setup — same 10-node cluster

Start nodes and register them as in Scenario 1, then:

### CLI commands — Mesh

```text
setMode multi
setReplicationDelayMs 500 500
setTopology mesh

# Write and immediately read from all nodes
put topokey mesh-value --target node-1
getAll topokey
```

Expected: most (or all) nodes already show `mesh-value` after one hop.

### CLI commands — Ring

```text
setTopology ring

# Write a different value and immediately read from all nodes
put topokey ring-value --target node-1
getAll topokey
```

Expected: nodes further along the ring (node-7, node-8, node-9, node-10) still
show the old `mesh-value` because the update has not propagated that far yet.

Wait for full convergence:

```text
# After enough hops * 500ms have elapsed
getAll topokey
```

Expected: all nodes show `ring-value`.

### Expected output

After the mesh PUT, `getAll topokey` shows all nodes at `mesh-value` almost
immediately.

After the ring PUT, `getAll topokey` shows nodes near the writer at `ring-value`
while distant nodes still display `mesh-value`. A second `getAll` after waiting
shows full convergence.

### Explanation

In a **mesh** topology every leader replicates directly to every other leader — O(1)
hops regardless of cluster size. In a **ring** topology each leader only forwards to
its immediate successor, so a write must traverse N−1 hops to reach all nodes. With
a non-zero replication delay this means ring convergence time scales linearly with
cluster size.

---

## Scenario 4 — Star Topology: Center Node as Bottleneck / SPOF

**Goal:** Show that in a star topology all replication passes through the center
node. Stopping the center node prevents writes from reaching any other node.

### Setup — 5 nodes (simpler to demonstrate)

**Terminals 1–5: start nodes**

```bash
$APP node --nodeId node-1 --port 9101
$APP node --nodeId node-2 --port 9102
$APP node --nodeId node-3 --port 9103
$APP node --nodeId node-4 --port 9104
$APP node --nodeId node-5 --port 9105
```

**Terminal 6: CLI REPL**

```bash
$APP cli
```

### CLI commands

```text
addNode node-1 127.0.0.1 9101
addNode node-2 127.0.0.1 9102
addNode node-3 127.0.0.1 9103
addNode node-4 127.0.0.1 9104
addNode node-5 127.0.0.1 9105

setMode multi
setTopology star
setStarCenter node-3
setReplicationDelayMs 0 0

# Normal write — replication goes through node-3 to everyone
put starkey before-kill --target node-1
getAll starkey
```

Expected: all nodes show `before-kill`.

Now **kill node-3** (press Ctrl+C in terminal 3).

```text
# Write again — node-3 is dead, replication cannot be forwarded
put starkey after-kill --target node-1
getAll starkey
```

Expected: only `node-1` shows `after-kill`; all other nodes still show `before-kill`
because node-3 (the hub) is unreachable and cannot relay the update.

### Expected output

```
# Before kill
> getAll starkey
node-1  before-kill  lamport=1
node-2  before-kill  lamport=1
node-3  before-kill  lamport=1
node-4  before-kill  lamport=1
node-5  before-kill  lamport=1

# node-3 killed

# After kill
> getAll starkey
node-1  after-kill   lamport=2   ← writer has new value
node-2  before-kill  lamport=1   ← stale, hub is dead
node-3  (unreachable)
node-4  before-kill  lamport=1   ← stale
node-5  before-kill  lamport=1   ← stale
```

### Explanation

A star topology routes all replication traffic through a single center node
(hub). This creates a **Single Point of Failure**: if the hub crashes, no replica
receives new writes even though the writing node itself is healthy. The hub is
also a throughput bottleneck because every write must traverse it twice (writer →
hub → target).

---

## Scenario 5 — Ring Topology Breaks Without removeNode

**Goal:** Show that killing a node in the middle of a ring without calling
`removeNode` breaks the ring chain. Writes propagate only to nodes that come
before the dead node in the ring order.

### Setup — same 5-node cluster as Scenario 4

Restart node-3 if it was stopped, and reconfigure:

```text
setTopology ring
setReplicationDelayMs 0 0

# Verify ring is intact
put ringkey before-break --target node-1
getAll ringkey
```

Expected: all 5 nodes show `before-break`.

Now **kill node-3** (Ctrl+C in terminal 3) **without** calling `removeNode`.

```text
# Write from node-1 — node-1 → node-2 → node-3 (dead) → chain stops
put ringkey after-break --target node-1
getAll ringkey
```

Expected:
- `node-1` and `node-2` show `after-break` (they are before node-3 in the ring)
- `node-3` is unreachable
- `node-4` and `node-5` still show `before-break` (they are after node-3, never
  receive the update)

### Expected output

```
# Before break — all nodes in sync
> getAll ringkey
node-1  before-break  lamport=1
node-2  before-break  lamport=1
node-3  before-break  lamport=1
node-4  before-break  lamport=1
node-5  before-break  lamport=1

# node-3 killed (no removeNode called)

# After break
> getAll ringkey
node-1  after-break   lamport=2   ← writer
node-2  after-break   lamport=2   ← received from node-1
node-3  (unreachable)             ← dead, chain stops here
node-4  before-break  lamport=1   ← never received update
node-5  before-break  lamport=1   ← never received update
```

Compare with the correct approach: calling `removeNode node-3` first would
re-link the ring so that `node-2` forwards directly to `node-4`, allowing all
surviving nodes to converge.

### Explanation

In a ring topology each node forwards to exactly one successor. If a node dies
without being removed from the cluster's node list, its predecessor still tries
to send to it and the forward chain terminates. Nodes that follow the dead node
in ring order are permanently cut off from new writes until the dead node is
explicitly removed with `removeNode` and the ring is repaired.
