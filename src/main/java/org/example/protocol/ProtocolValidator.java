package org.example.protocol;

import org.example.protocol.ProtocolConstants.ErrorCode;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.OperationType;
import org.example.protocol.ProtocolConstants.ReplicationMode;
import org.example.protocol.model.ProtocolMessages;

import java.util.Optional;

public final class ProtocolValidator {
    private ProtocolValidator() {
    }

    public static Optional<ValidationError> validateClientRequest(ProtocolMessages.ClientRequest request) {
        if (request == null) {
            return invalid("Request body is missing");
        }

        Optional<ValidationError> baseFields = validateBaseRequestFields(request);
        if (baseFields.isPresent()) {
            return baseFields;
        }

        MessageType type = request.type();
        if (!isClientType(type)) {
            return invalid("Unsupported client message type: " + type);
        }

        if (type == MessageType.CLIENT_PUT) {
            Optional<ValidationError> keyError = validateKey(request.key());
            if (keyError.isPresent()) {
                return keyError;
            }
            if (request.value() == null) {
                return invalid("value must be present for CLIENT_PUT");
            }
        } else if (type == MessageType.CLIENT_GET) {
            Optional<ValidationError> keyError = validateKey(request.key());
            if (keyError.isPresent()) {
                return keyError;
            }
        }

        return Optional.empty();
    }

    public static Optional<ValidationError> validateReplicationEvent(ProtocolMessages.ReplicationEvent event) {
        if (event == null) {
            return invalid("Replication event is missing");
        }

        if (isBlank(event.operationId())) {
            return invalid("operationId is required");
        }
        if (isBlank(event.originNodeId())) {
            return invalid("originNodeId is required");
        }
        if (event.operationType() == null) {
            return invalid("operationType is required");
        }

        Optional<ValidationError> keyError = validateKey(event.key());
        if (keyError.isPresent()) {
            return keyError;
        }

        if (event.operationType() == OperationType.PUT && event.value() == null) {
            return invalid("value must be present for PUT operation");
        }

        return Optional.empty();
    }

    public static Optional<ValidationError> validateClusterUpdate(ProtocolMessages.ClusterUpdate update) {
        if (update == null) {
            return invalid("CLUSTER_UPDATE payload is missing");
        }

        ClusterConfig config = update.clusterConfig();
        if (config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI) {
            if (update.members() == null || update.members().isEmpty()) {
                return invalid("members must contain at least one node");
            }
        } else if (config != null && config.mode() == ProtocolConstants.ClusterMode.LEADERLESS) {
            if (update.members() == null || update.members().isEmpty()) {
                return invalid("members must contain at least one node");
            }
        } else {
            // Single mode: original validation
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

        return validateClusterConfig(update.clusterConfig(), update.members().size());
    }

    public static Optional<ValidationError> validateClusterConfig(ClusterConfig config, int clusterSize) {
        if (config == null) {
            return invalid("clusterConfig is required");
        }
        if (clusterSize <= 0) {
            return invalid("cluster size must be greater than zero");
        }
        if (config.replicationMode() == null) {
            return invalid("replication mode is required");
        }

        int rf = config.replicationFactor();
        if (rf < 1) {
            return invalid("RF must be >= 1");
        }
        if (rf > clusterSize) {
            return invalid("RF must be <= cluster size");
        }
        if (config.replicationDelayMinMs() < 0 || config.replicationDelayMaxMs() < 0) {
            return invalid("replication delay must be >= 0");
        }
        if (config.replicationDelayMinMs() > config.replicationDelayMaxMs()) {
            return invalid("replication delay min must be <= max");
        }

        if (config.replicationMode() == ReplicationMode.SEMI_SYNC) {
            Integer k = config.semiSyncAcks();
            if (k == null) {
                return invalid("K (semiSyncAcks) is required for semi-sync mode");
            }
            if (k < 1 || k > rf - 1) {
                return invalid("K must be in range [1, RF-1] for semi-sync mode");
            }
        }

        if (config.mode() == ProtocolConstants.ClusterMode.MULTI) {
            Optional<ValidationError> multiError = validateMultiLeaderConfig(config, clusterSize);
            if (multiError.isPresent()) {
                return multiError;
            }
        }

        if (config.mode() == ProtocolConstants.ClusterMode.LEADERLESS) {
            Optional<ValidationError> leaderlessError = validateLeaderlessConfig(config);
            if (leaderlessError.isPresent()) {
                return leaderlessError;
            }
        }

        return Optional.empty();
    }

    public static Optional<ValidationError> validateLeaderlessConfig(ClusterConfig config) {
        int w = config.writeQuorum();
        int r = config.readQuorum();
        if (w < 1 || w > 5) {
            return Optional.of(new ValidationError(ProtocolConstants.ErrorCode.INVALID_CONFIG,
                    "W must be in range [1, 5]"));
        }
        if (r < 1 || r > 5) {
            return Optional.of(new ValidationError(ProtocolConstants.ErrorCode.INVALID_CONFIG,
                    "R must be in range [1, 5]"));
        }
        if (w + r <= 5) {
            return Optional.of(new ValidationError(ProtocolConstants.ErrorCode.INVALID_CONFIG,
                    "W + R must be > 5 (N=5), got W=" + w + " R=" + r));
        }
        return Optional.empty();
    }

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
        // starCenterId is validated at usage time, not here — allows setTopology star before setStarCenter
        return Optional.empty();
    }

    private static Optional<ValidationError> validateBaseRequestFields(ProtocolMessages.ClientRequest request) {
        if (isBlank(request.requestId())) {
            return invalid("requestId is required");
        }
        if (isBlank(request.clientId())) {
            return invalid("clientId is required");
        }
        if (request.type() == null) {
            return invalid("type is required");
        }
        return Optional.empty();
    }

    private static boolean isClientType(MessageType type) {
        return type == MessageType.CLIENT_PUT
                || type == MessageType.CLIENT_GET
                || type == MessageType.CLIENT_DUMP
                || type == MessageType.CLIENT_DUMP_HINTS;
    }

    private static Optional<ValidationError> validateKey(String key) {
        if (isBlank(key)) {
            return invalid("key must be a non-empty string");
        }
        if (containsWhitespace(key)) {
            return invalid("key must not contain whitespace");
        }
        return Optional.empty();
    }

    private static Optional<ValidationError> invalid(String message) {
        return Optional.of(new ValidationError(ErrorCode.BAD_REQUEST, message));
    }

    private static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static boolean containsWhitespace(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (Character.isWhitespace(value.charAt(i))) {
                return true;
            }
        }
        return false;
    }
}
