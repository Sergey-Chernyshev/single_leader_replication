# Initial Codebase Scan

Facts:
- The repository is a Gradle Java project named `single_leader_replication`.
- The application has three entry modes: `node`, `cli`, and `benchmark`.
- Main packages are `benchmark`, `cli`, `cluster`, `node`, `protocol`, and `replication`.
- The system uses TCP with JSON Lines payloads.
- Storage is an in-memory key-value map.
- Followers reject direct client writes with `NOT_LEADER`; write proxying is not implemented.
- The leader applies a write locally before replication fan-out.
- Replication supports `async`, `semi-sync`, and `sync`.
- Semi-sync waits for `K` follower acknowledgements; sync waits for `RF - 1`.
- Follower deduplication uses `operationId` with a 5-minute TTL map and periodic cleanup.
- Benchmarking writes CSV metrics and can run a required 18-scenario matrix.

Observations:
- `ClusterState` is reused on both node and CLI sides as the local source of membership and replication config.
- The replication coordinator keeps pending operations in memory and retries background delivery on a fixed interval.
- Config validation is centralized in `ProtocolValidator`.
- The codebase is compact and intentionally educational rather than production-grade.

Conclusions:
- The project is already an implementation of the assignment, not just a scaffold.
- The highest-value next engineering step is automated testing around replication guarantees and config transitions.
