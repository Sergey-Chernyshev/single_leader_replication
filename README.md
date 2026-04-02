# Single-Leader / Multi-Leader Replication

Distributed key-value store with single-leader and multi-leader replication modes.

## Build & Run

```bash
./gradlew installDist
APP=build/install/single_leader_replication/bin/single_leader_replication
```

### Start nodes
```bash
$APP node --nodeId node-1 --port 9001
$APP node --nodeId node-2 --port 9002
# ... up to 10 nodes
```

### CLI
```bash
$APP cli
```

## Architecture

- **Node** — key-value storage process with TCP server
- **CLI** — cluster management and data operations
- **Benchmark** — performance testing

### Packages
- `protocol/` — message types, validation, cluster config
- `cluster/` — membership and cluster state
- `node/storage/` — key-value stores (plain and versioned)
- `node/network/` — TCP server and JSON codec
- `replication/` — single-leader and multi-leader coordinators
- `cli/` — interactive CLI
- `benchmark/` — benchmark runner

## Protocol

JSON Lines over TCP. Message types:
- `CLIENT_PUT`, `CLIENT_GET`, `CLIENT_DUMP` — client operations
- `REPL_PUT` — replication messages with `operationId`, `originNodeId`, `sourceNodeId`, `version`
- `REPL_ACK` — replication acknowledgement
- `CLUSTER_UPDATE` — membership and config broadcast

## Multi-Leader Mode

### Lamport Clock
Each node maintains a local Lamport counter:
- On local PUT: `L = L + 1`, version = `(L, nodeId)`
- On receiving replication: `L = max(L, remoteLamport) + 1`
- The original version from the message is stored (not the updated local L)

### Version Comparison (LWW)
```
(l1, n1) > (l2, n2) if l1 > l2, or l1 == l2 && n1 > n2 (lexicographic)
```
When receiving a replicated value: apply only if `incoming.version > local.version`.

### Topologies
- **Mesh**: origin broadcasts to ALL nodes. No forwarding by receivers. Fastest convergence, highest traffic.
- **Ring**: nodes sorted by ID form a ring. Each forwards to next. Deduplication prevents loops. Slowest convergence.
- **Star**: non-center sends to center; center broadcasts to all others. Single point of failure.

### Replication Delay
`setReplicationDelayMs <min> <max>` — applied before sending in multi-leader mode.

## Benchmarks

```bash
$APP benchmark --nodes node-1=127.0.0.1:9001,...,node-10=127.0.0.1:9010 \
  --clusterMode multi --topology mesh --keySpace 10000 \
  --mode async --rf 1 --threads 16 --putRatio 0.8 --totalOps 200000

# Run all 12 required scenarios:
$APP benchmark --nodes ... --multiMatrix true
```

Results are saved to `benchmarks/results.csv`.
