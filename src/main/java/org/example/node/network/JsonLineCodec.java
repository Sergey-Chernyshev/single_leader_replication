package org.example.node.network;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.cluster.NodeEndpoint;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.OperationType;
import org.example.protocol.ProtocolConstants.ReplicationMode;
import org.example.protocol.model.ProtocolMessages;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class JsonLineCodec {
    private final ObjectMapper objectMapper = new ObjectMapper();

    public JsonNode parseTree(String line) {
        try {
            return objectMapper.readTree(line);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed JSON payload", e);
        }
    }

    public ProtocolMessages.ClientRequest parseClientRequest(String line) {
        JsonNode root = parseTree(line);
        MessageType type = readMessageType(root);
        return toClientRequest(root, type);
    }

    public String tryExtractRequestId(String line) {
        try {
            JsonNode root = parseTree(line);
            return readText(root, "requestId");
        } catch (Exception e) {
            return null;
        }
    }

    public String toJsonLine(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload) + System.lineSeparator();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize payload", e);
        }
    }

    public MessageType readMessageType(JsonNode root) {
        String rawType = readText(root, "type");
        if (rawType == null || rawType.isBlank()) {
            throw new IllegalArgumentException("type is required");
        }
        try {
            return MessageType.valueOf(rawType);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unsupported message type: " + rawType, e);
        }
    }

    public ProtocolMessages.ClientRequest toClientRequest(JsonNode root, MessageType type) {
        return new ProtocolMessages.ClientRequest(
                readText(root, "requestId"),
                readText(root, "clientId"),
                type,
                readText(root, "key"),
                readText(root, "value")
        );
    }

    public ProtocolMessages.ClusterUpdate toClusterUpdate(JsonNode root) {
        String leaderNodeId = readText(root, "leaderNodeId");
        Map<String, NodeEndpoint> members = parseMembers(root.get("members"));
        ClusterConfig clusterConfig = parseClusterConfig(root.get("clusterConfig"));
        return new ProtocolMessages.ClusterUpdate(leaderNodeId, members, clusterConfig);
    }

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

    private ProtocolMessages.Version parseVersion(JsonNode versionNode) {
        if (versionNode == null || versionNode.isNull() || !versionNode.isObject()) {
            return null;
        }
        long lamport = versionNode.has("lamport") ? versionNode.get("lamport").asLong(0) : 0;
        String nodeId = readText(versionNode, "nodeId");
        return new ProtocolMessages.Version(lamport, nodeId);
    }

    public ProtocolMessages.ReplicationAck toReplicationAck(JsonNode root) {
        String operationId = readText(root, "operationId");
        String fromNodeId = readText(root, "fromNodeId");
        return new ProtocolMessages.ReplicationAck(operationId, fromNodeId);
    }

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
            if (payloadNode != null && !payloadNode.isNull() && payloadNode.isObject()) {
                payload = objectMapper.convertValue(payloadNode,
                        new TypeReference<Map<String, String>>() {});
            }

            Map<String, Map<String, Object>> versionedPayload = null;
            JsonNode vpNode = root.get("versionedPayload");
            if (vpNode != null && !vpNode.isNull() && vpNode.isObject()) {
                versionedPayload = objectMapper.convertValue(vpNode,
                        new TypeReference<Map<String, Map<String, Object>>>() {});
            }

            return new ProtocolMessages.NodeResponse(requestId, status, errorCode, errorMessage,
                    leaderNodeId, value, payload, versionedPayload);
        } catch (Exception e) {
            throw new IllegalArgumentException("Malformed node response payload", e);
        }
    }

    public String readText(JsonNode root, String fieldName) {
        JsonNode node = root.get(fieldName);
        if (node == null || node.isNull()) {
            return null;
        }
        return node.asText();
    }

    private Map<String, NodeEndpoint> parseMembers(JsonNode membersNode) {
        if (membersNode == null || membersNode.isNull() || !membersNode.isObject()) {
            return new HashMap<String, NodeEndpoint>();
        }

        Map<String, Map<String, Object>> rawMembers = objectMapper.convertValue(
                membersNode,
                new TypeReference<Map<String, Map<String, Object>>>() {
                }
        );

        Map<String, NodeEndpoint> members = new HashMap<String, NodeEndpoint>();
        for (Map.Entry<String, Map<String, Object>> entry : rawMembers.entrySet()) {
            String memberId = entry.getKey();
            Map<String, Object> rawNode = entry.getValue();

            if (rawNode == null) {
                continue;
            }

            String nodeId = asString(rawNode.get("nodeId"));
            if (nodeId == null || nodeId.isBlank()) {
                nodeId = memberId;
            }
            String host = asString(rawNode.get("host"));
            int port = asIntOrNegativeOne(rawNode.get("port"));

            if (host == null || host.isBlank() || port <= 0) {
                continue;
            }

            members.put(memberId, new NodeEndpoint(nodeId, host, port));
        }
        return members;
    }

    private ClusterConfig parseClusterConfig(JsonNode clusterConfigNode) {
        if (clusterConfigNode == null || clusterConfigNode.isNull() || !clusterConfigNode.isObject()) {
            return null;
        }

        String rawMode = readText(clusterConfigNode, "replicationMode");
        ReplicationMode replicationMode = null;
        if (rawMode != null && !rawMode.isBlank()) {
            replicationMode = ReplicationMode.valueOf(rawMode);
        }

        int replicationFactor = readIntOrZero(clusterConfigNode, "replicationFactor");
        Integer semiSyncAcks = readSemiSyncAcks(clusterConfigNode);
        int replicationDelayMinMs = readIntOrZero(clusterConfigNode, "replicationDelayMinMs");
        int replicationDelayMaxMs = readIntOrZero(clusterConfigNode, "replicationDelayMaxMs");

        String rawClusterMode = readText(clusterConfigNode, "mode");
        org.example.protocol.ProtocolConstants.ClusterMode clusterMode = null;
        if (rawClusterMode != null && !rawClusterMode.isBlank()) {
            try { clusterMode = org.example.protocol.ProtocolConstants.ClusterMode.valueOf(rawClusterMode); } catch (Exception ignored) {}
        }

        String rawTopology = readText(clusterConfigNode, "topology");
        org.example.protocol.ProtocolConstants.Topology topology = null;
        if (rawTopology != null && !rawTopology.isBlank()) {
            try { topology = org.example.protocol.ProtocolConstants.Topology.valueOf(rawTopology); } catch (Exception ignored) {}
        }

        String starCenterId = readText(clusterConfigNode, "starCenterId");

        Set<String> leaderNodeIds = parseStringSet(clusterConfigNode.get("leaderNodeIds"));

        Set<String> homeReplicaIds = parseStringSet(clusterConfigNode.get("homeReplicaIds"));
        Set<String> spareNodeIds = parseStringSet(clusterConfigNode.get("spareNodeIds"));
        int writeQuorum = readIntOrZero(clusterConfigNode, "writeQuorum");
        if (writeQuorum == 0) writeQuorum = 3;
        int readQuorum = readIntOrZero(clusterConfigNode, "readQuorum");
        if (readQuorum == 0) readQuorum = 3;

        String rawWriteQuorumMode = readText(clusterConfigNode, "writeQuorumMode");
        ProtocolConstants.WriteQuorumMode writeQuorumMode = ProtocolConstants.WriteQuorumMode.STRICT;
        if (rawWriteQuorumMode != null && !rawWriteQuorumMode.isBlank()) {
            try { writeQuorumMode = ProtocolConstants.WriteQuorumMode.valueOf(rawWriteQuorumMode); } catch (Exception ignored) {}
        }

        return new ClusterConfig(
                replicationMode,
                replicationFactor,
                semiSyncAcks,
                replicationDelayMinMs,
                replicationDelayMaxMs,
                clusterMode,
                topology,
                starCenterId,
                leaderNodeIds,
                homeReplicaIds,
                spareNodeIds,
                writeQuorum,
                readQuorum,
                writeQuorumMode
        );
    }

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

    private int readIntOrZero(JsonNode root, String fieldName) {
        JsonNode node = root.get(fieldName);
        if (node == null || node.isNull()) {
            return 0;
        }
        if (!node.isInt() && !node.isLong() && !node.isTextual()) {
            return 0;
        }
        try {
            return node.asInt();
        } catch (Exception e) {
            return 0;
        }
    }

    private Integer readSemiSyncAcks(JsonNode root) {
        JsonNode node = root.get("semiSyncAcks");
        if (node == null || node.isNull()) {
            return null;
        }
        try {
            return node.asInt();
        } catch (Exception e) {
            return null;
        }
    }

    private String asString(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    private int asIntOrNegativeOne(Object value) {
        if (value == null) {
            return -1;
        }
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        try {
            return Integer.parseInt(String.valueOf(value));
        } catch (NumberFormatException e) {
            return -1;
        }
    }
}
