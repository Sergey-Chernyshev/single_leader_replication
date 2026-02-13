package org.example.protocol.model;

import org.example.cluster.NodeEndpoint;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants.ErrorCode;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.OperationType;
import org.example.protocol.ProtocolConstants.ResponseStatus;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public final class ProtocolMessages {
    private ProtocolMessages() {
    }

    public record ClientRequest(String requestId, String clientId, MessageType type, String key, String value) {

        public static ClientRequest put(String requestId, String clientId, String key, String value) {
            return new ClientRequest(requestId, clientId, MessageType.CLIENT_PUT, key, value);
        }

        public static ClientRequest get(String requestId, String clientId, String key) {
            return new ClientRequest(requestId, clientId, MessageType.CLIENT_GET, key, null);
        }

        public static ClientRequest dump(String requestId, String clientId) {
            return new ClientRequest(requestId, clientId, MessageType.CLIENT_DUMP, null, null);
        }
    }

    public record ReplicationEvent(
            String operationId,
            String originNodeId,
            OperationType operationType,
            String key,
            String value
    ) {
    }

    public record ReplicationAck(String operationId, String fromNodeId) {
    }

    public record ClusterUpdate(String leaderNodeId, Map<String, NodeEndpoint> members, ClusterConfig clusterConfig) {
        public ClusterUpdate(
                String leaderNodeId,
                Map<String, NodeEndpoint> members,
                ClusterConfig clusterConfig
        ) {
            this.leaderNodeId = leaderNodeId;
            this.members = copyNodes(members);
            this.clusterConfig = clusterConfig;
        }
    }

    public record NodeResponse(
            String requestId,
            ResponseStatus status,
            ErrorCode errorCode,
            String errorMessage,
            String leaderNodeId,
            String value,
            Map<String, String> payload
    ) {
        public NodeResponse(
                String requestId,
                ResponseStatus status,
                ErrorCode errorCode,
                String errorMessage,
                String leaderNodeId,
                String value,
                Map<String, String> payload
        ) {
            this.requestId = requestId;
            this.status = status;
            this.errorCode = errorCode;
            this.errorMessage = errorMessage;
            this.leaderNodeId = leaderNodeId;
            this.value = value;
            this.payload = copyPayload(payload);
        }

        public static NodeResponse ok(String requestId) {
            return new NodeResponse(requestId, ResponseStatus.OK, null, null, null, null, null);
        }

        public static NodeResponse okWithValue(String requestId, String value) {
            return new NodeResponse(requestId, ResponseStatus.OK, null, null, null, value, null);
        }

        public static NodeResponse okWithPayload(String requestId, Map<String, String> payload) {
            return new NodeResponse(requestId, ResponseStatus.OK, null, null, null, null, payload);
        }

        public static NodeResponse error(String requestId, ErrorCode errorCode, String message) {
            return new NodeResponse(requestId, ResponseStatus.ERROR, errorCode, message, null, null, null);
        }

        public static NodeResponse notLeader(String requestId, String leaderNodeId) {
            return new NodeResponse(
                    requestId,
                    ResponseStatus.ERROR,
                    ErrorCode.NOT_LEADER,
                    "Request must be sent to leader",
                    leaderNodeId,
                    null,
                    null
            );
        }
    }

    private static Map<String, NodeEndpoint> copyNodes(Map<String, NodeEndpoint> members) {
        if (members == null || members.isEmpty()) {
            return Collections.emptyMap();
        }
        return Map.copyOf(members);
    }

    private static Map<String, String> copyPayload(Map<String, String> payload) {
        if (payload == null || payload.isEmpty()) {
            return Collections.emptyMap();
        }
        return Map.copyOf(payload);
    }
}
