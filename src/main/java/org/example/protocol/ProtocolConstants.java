package org.example.protocol;

public final class ProtocolConstants {
    private ProtocolConstants() {
    }

    public enum MessageType {
        CLIENT_PUT,
        CLIENT_GET,
        CLIENT_DUMP,
        REPL_PUT,
        REPL_ACK,
        CLUSTER_UPDATE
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
        UNKNOWN_NODE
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
