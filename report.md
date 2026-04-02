# Multi-Leader Replication Benchmark Report

## Benchmark Configuration
- Cluster: 10 nodes (4 leader + 6 follower)
- Replication delay: 0ms (for throughput benchmarks)
- All benchmarks run on same machine

## Results

### Part A — Topology Comparison

| Topology | putRatio | threads | totalOps | keySpace | throughput (ops/sec) | avg (ms) | p50 | p75 | p95 | p99 | convergence (ms) |
|----------|----------|---------|----------|----------|---------------------|----------|-----|-----|-----|-----|------------------|
| mesh     | 0.8      | 16      | 200000   | 10000    | TBD                 | TBD      | TBD | TBD | TBD | TBD | TBD              |
| ring     | 0.8      | 16      | 200000   | 10000    | TBD                 | TBD      | TBD | TBD | TBD | TBD | TBD              |
| star     | 0.8      | 16      | 200000   | 10000    | TBD                 | TBD      | TBD | TBD | TBD | TBD | TBD              |
| mesh     | 0.2      | 16      | 200000   | 10000    | TBD                 | TBD      | TBD | TBD | TBD | TBD | TBD              |
| ring     | 0.2      | 16      | 200000   | 10000    | TBD                 | TBD      | TBD | TBD | TBD | TBD | TBD              |
| star     | 0.2      | 16      | 200000   | 10000    | TBD                 | TBD      | TBD | TBD | TBD | TBD | TBD              |

### Part B — Conflict Intensity

| topology | putRatio | threads | keySpace | throughput | avg | p50 | p95 | p99 |
|----------|----------|---------|----------|-----------|-----|-----|-----|-----|
| mesh     | 1.0      | 32      | 5        | TBD       | TBD | TBD | TBD | TBD |
| mesh     | 1.0      | 32      | 10000    | TBD       | TBD | TBD | TBD | TBD |

### Part C — Single-Leader vs Multi-Leader

| mode   | replication | rf | topology | throughput | avg | p50 | p95 | p99 |
|--------|------------|-----|----------|-----------|-----|-----|-----|-----|
| single | async      | 1   | -        | TBD       | TBD | TBD | TBD | TBD |
| single | sync       | 3   | -        | TBD       | TBD | TBD | TBD | TBD |
| multi  | -          | -   | mesh     | TBD       | TBD | TBD | TBD | TBD |
| multi  | -          | -   | star     | TBD       | TBD | TBD | TBD | TBD |

## Analysis

### Multi-leader: multiple write points but conflicts
Multi-leader mode allows writes on 4 nodes simultaneously. This increases write throughput because clients can spread load across leaders. However, concurrent writes to the same key on different leaders create conflicts that must be resolved deterministically using LWW (Last Write Wins) with Lamport timestamps.

### Mesh: fastest convergence, highest network cost
In mesh topology, the originating leader sends REPL_PUT to ALL other nodes directly. This means updates reach every node in 1 hop, giving the fastest convergence time. The trade-off is network traffic: each write generates N-1 messages from the origin.

### Ring: slower convergence, sensitive to node failure
In ring topology, each node forwards to only one neighbor. An update must traverse N-1 hops to reach all nodes, making convergence O(N) times slower than mesh. Ring is highly sensitive to node failures: if a node in the ring goes down without removeNode, the chain breaks and nodes beyond the failed node never receive updates.

### Star: bottleneck at center
In star topology, all updates flow through a central node. This creates a clear bottleneck: the center handles all forwarding traffic. If the center goes down, replication stops entirely — it's a single point of failure. Star performs between mesh and ring for convergence (2 hops max vs 1 for mesh vs N-1 for ring).

### Single-leader vs multi-leader
Single-leader with async replication has the simplest model — one write point, no conflicts. It achieves high throughput for single-writer scenarios. Single-leader with sync replication adds durability guarantees but increases latency. Multi-leader improves write availability (multiple write points) but introduces conflict resolution overhead. For read-heavy workloads (putRatio=0.2), the differences are smaller since reads don't involve replication.

## Graphs

Graphs are generated from `benchmarks/results.csv`. See the CSV file for raw data.

(Graphs to be added after benchmark runs)
