# Current Architecture

Overview:
- A single Java application exposes three runtime modes: `node`, `cli`, and `benchmark`.
- Transport is raw TCP with one JSON document per line.
- Storage is in-memory only.

Modules and responsibilities:
- `org.example.Main`
  - Dispatches startup into `node`, `cli`, or `benchmark`.
- `org.example.node`
  - `NodeApp` wires node runtime pieces together.
  - `NodeRequestHandler` validates requests, serves reads, rejects follower writes, applies cluster updates, deduplicates replication events, and applies optional replication delay.
- `org.example.node.network`
  - `NodeTcpServer` accepts TCP connections and routes decoded messages by type.
  - `JsonLineCodec` serializes and deserializes protocol messages.
- `org.example.node.storage`
  - `KeyValueStore` abstraction with `InMemoryKeyValueStore` backed by `ConcurrentHashMap`.
- `org.example.cluster`
  - `ClusterState` stores membership, current leader ID, and current replication config.
  - `NodeEndpoint` identifies nodes by `nodeId`, `host`, and `port`.
- `org.example.protocol`
  - `ProtocolConstants`, `ClusterConfig`, `ProtocolValidator`, and `ValidationError` define message types and validation rules.
- `org.example.protocol.model`
  - `ProtocolMessages` contains record-based request, response, update, replication, and ack payloads.
- `org.example.replication`
  - `DefaultReplicationCoordinator` performs leader-side replication, tracks pending follower acknowledgements, retries async delivery in the background, and enforces sync/semi-sync hot-path waiting.
  - `ReplicationRpcClient` sends replication messages to follower nodes over TCP.
- `org.example.cli`
  - `CliApp` manages cluster membership/config and sends client requests to nodes.
  - `CliNodeClient` is the TCP client for CLI-to-node communication.
- `org.example.benchmark`
  - `BenchmarkRunner` broadcasts cluster config, drives workload generation, and appends latency/throughput metrics to CSV.

Key abstractions:
- `ClusterState` is the shared mutable control-plane state inside each process.
- `ProtocolMessages.*` records are the wire-model boundary between CLI, nodes, and replication code.
- `ReplicationCoordinator` is the node-side abstraction for write replication policy.

Data and control flow:
- Client write:
  - CLI sends `CLIENT_PUT` to a node.
  - Non-leader nodes return `NOT_LEADER`.
  - Leader writes to local in-memory store first, then creates a replication event for followers.
  - In `async`, leader returns immediately and retries background delivery until followers ack or membership changes.
  - In `sync` and `semi-sync`, leader waits for the required follower ack count in the hot path, then returns `OK` or `NOT_ENOUGH_REPLICAS`.
- Client read:
  - CLI sends `CLIENT_GET` or `CLIENT_DUMP` directly to any target node.
  - Node serves data from its local in-memory store.
- Cluster management:
  - CLI mutates its local `ClusterState`, validates the resulting config, then broadcasts `CLUSTER_UPDATE` to all known nodes.
  - Nodes replace membership/config snapshots and notify the replication coordinator about removed followers.
- Replication on follower:
  - Follower validates the replication event.
  - Follower deduplicates by `operationId` with a 5-minute TTL map.
  - Follower optionally sleeps for configured replication delay and then applies the write locally.

Dependencies and interactions:
- Only external runtime dependency is Jackson Databind for JSON.
- Tests are not currently implemented.
