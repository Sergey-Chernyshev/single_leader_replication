package org.example.protocol;

public final class ProtocolConstants {
    private ProtocolConstants() {
    }

    public enum MessageType {
        CLIENT_PUT,
        CLIENT_GET,
        CLIENT_DUMP,
        CLIENT_DUMP_HINTS,
        REPL_PUT,
        REPL_ACK,
        CLUSTER_UPDATE,
        REPL_WRITE,
        REPL_WRITE_ACK,
        READ_QUERY,
        READ_RESPONSE,
        HINTED_HANDOFF_TRANSFER,
        HINTED_HANDOFF_ACK,
        MERKLE_ROOT_REQUEST,
        MERKLE_ROOT_RESPONSE,
        MERKLE_DIFF_REQUEST,
        MERKLE_DIFF_RESPONSE,
        MERKLE_RECORDS_TRANSFER,
        MERKLE_RECORDS_ACK,
        WIPE_DATA,
        RUN_HINTED_HANDOFF
    }

    public enum ResponseStatus {
        OK,
        ERROR
    }

    public enum ErrorCode {
        NOT_LEADER,
        NOT_ENOUGH_REPLICAS,
        TIMEOUT,
        BAD_REQUEST,
        UNKNOWN_NODE,
        NOT_LEADER_FOR_WRITE,
        INVALID_MODE,
        INVALID_TOPOLOGY,
        INVALID_CONFIG,
        NODE_UNAVAILABLE
    }

    public enum ClusterMode {
        SINGLE,
        MULTI,
        LEADERLESS
    }

    public enum WriteQuorumMode {
        STRICT,
        SLOPPY
    }

    public enum Topology {
        MESH,
        RING,
        STAR
    }

    public enum OperationType {
        PUT,
        DELETE
    }

    public enum ReplicationMode {
        ASYNC,
        SEMI_SYNC,
        SYNC
    }
}
