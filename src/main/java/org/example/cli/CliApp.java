package org.example.cli;

import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.ReplicationMode;
import org.example.protocol.ProtocolConstants.ResponseStatus;
import org.example.protocol.ProtocolValidator;
import org.example.protocol.ValidationError;
import org.example.protocol.model.ProtocolMessages;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

public class CliApp {
    private final ClusterState clusterState = new ClusterState();
    private final CliNodeClient nodeClient = new CliNodeClient(new JsonLineCodec());

    public void run(String[] args) {
        clusterState.setClusterConfig(ClusterConfig.defaults());

        if (args.length == 0) {
            runRepl();
            return;
        }
        executeCommand(new ArrayList<String>(List.of(args)));
    }

    private void runRepl() {
        System.out.println("CLI started. Type 'help' to show commands, 'exit' to quit.");
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            while (true) {
                System.out.print("> ");
                String line = reader.readLine();
                if (line == null) {
                    break;
                }
                List<String> tokens = tokenize(line);
                if (tokens.isEmpty()) {
                    continue;
                }
                if (!executeCommand(tokens)) {
                    break;
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("CLI I/O error: " + e.getMessage(), e);
        }
    }

    private boolean executeCommand(List<String> tokens) {
        String command = tokens.get(0).toLowerCase();
        switch (command) {
            case "help":
                printHelp();
                return true;
            case "exit":
            case "quit":
                return false;
            case "addnode":
                addNode(tokens);
                return true;
            case "removenode":
                removeNode(tokens);
                return true;
            case "listnodes":
                listNodes();
                return true;
            case "setleader":
                setLeader(tokens);
                return true;
            case "setreplication":
                setReplication(tokens);
                return true;
            case "setrf":
                setRf(tokens);
                return true;
            case "setsemisyncacks":
                setSemiSyncAcks(tokens);
                return true;
            case "setreplicationdelayms":
                setReplicationDelay(tokens);
                return true;
            case "put":
                put(tokens);
                return true;
            case "get":
                get(tokens);
                return true;
            case "dump":
                dump(tokens);
                return true;
            default:
                System.out.println("Unknown command: " + tokens.get(0));
                printHelp();
                return true;
        }
    }

    private void addNode(List<String> tokens) {
        if (tokens.size() != 4) {
            System.out.println("Usage: addNode <nodeId> <host> <port>");
            return;
        }
        String nodeId = tokens.get(1);
        String host = tokens.get(2);
        int port = parseInt(tokens.get(3), "port");
        if (port < 1 || port > 65535) {
            System.out.println("port must be in range [1, 65535]");
            return;
        }

        clusterState.addNode(new NodeEndpoint(nodeId, host, port));
        if (clusterState.getLeaderNodeId() == null) {
            clusterState.setLeaderNodeId(nodeId);
        }
        broadcastClusterUpdate();
        System.out.printf("Node added: %s %s:%d%n", nodeId, host, port);
    }

    private void removeNode(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: removeNode <nodeId>");
            return;
        }
        String nodeId = tokens.get(1);
        boolean existed = clusterState.hasNode(nodeId);
        if (!existed) {
            System.out.println("Unknown node: " + nodeId);
            return;
        }

        clusterState.removeNode(nodeId);
        if (nodeId.equals(clusterState.getLeaderNodeId())) {
            String newLeader = clusterState.getMembersSnapshot().keySet().stream().findFirst().orElse(null);
            clusterState.setLeaderNodeId(newLeader);
        }
        broadcastClusterUpdate();
        System.out.println("Node removed: " + nodeId);
    }

    private void listNodes() {
        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
        if (members.isEmpty()) {
            System.out.println("No nodes in cluster.");
            return;
        }
        String leaderNodeId = clusterState.getLeaderNodeId();
        System.out.println("Cluster nodes:");
        for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
            NodeEndpoint endpoint = entry.getValue();
            String mark = entry.getKey().equals(leaderNodeId) ? " [leader]" : "";
            System.out.printf("- %s %s:%d%s%n", endpoint.nodeId(), endpoint.host(), endpoint.port(), mark);
        }
    }

    private void setLeader(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setLeader <nodeId>");
            return;
        }
        String nodeId = tokens.get(1);
        if (!clusterState.hasNode(nodeId)) {
            System.out.println("Unknown node: " + nodeId);
            return;
        }
        clusterState.setLeaderNodeId(nodeId);
        broadcastClusterUpdate();
        System.out.println("Leader set to: " + nodeId);
    }

    private void setReplication(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setReplication async|semi-sync|sync");
            return;
        }
        ReplicationMode mode = parseReplicationMode(tokens.get(1));
        if (mode == null) {
            return;
        }

        ClusterConfig current = clusterState.getClusterConfig();
        Integer semiSyncAcks = current.semiSyncAcks();
        if (mode == ReplicationMode.SEMI_SYNC && semiSyncAcks == null) {
            semiSyncAcks = 1;
        }
        ClusterConfig updated = new ClusterConfig(
                mode,
                current.replicationFactor(),
                semiSyncAcks,
                current.replicationDelayMinMs(),
                current.replicationDelayMaxMs()
        );
        if (!applyClusterConfig(updated)) {
            return;
        }
        System.out.println("Replication mode set to: " + mode.name());
    }

    private void setRf(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setRF <int>");
            return;
        }
        int rf = parseInt(tokens.get(1), "RF");
        if (rf <= 0) {
            return;
        }

        ClusterConfig current = clusterState.getClusterConfig();
        ClusterConfig updated = new ClusterConfig(
                current.replicationMode(),
                rf,
                current.semiSyncAcks(),
                current.replicationDelayMinMs(),
                current.replicationDelayMaxMs()
        );
        if (!applyClusterConfig(updated)) {
            return;
        }
        System.out.println("RF set to: " + rf);
    }

    private void setSemiSyncAcks(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setSemiSyncAcks <int>");
            return;
        }
        int acks = parseInt(tokens.get(1), "K");
        if (acks <= 0) {
            return;
        }

        ClusterConfig current = clusterState.getClusterConfig();
        ClusterConfig updated = new ClusterConfig(
                current.replicationMode(),
                current.replicationFactor(),
                acks,
                current.replicationDelayMinMs(),
                current.replicationDelayMaxMs()
        );
        if (!applyClusterConfig(updated)) {
            return;
        }
        System.out.println("Semi-sync ACK threshold K set to: " + acks);
    }

    private void setReplicationDelay(List<String> tokens) {
        if (tokens.size() != 3) {
            System.out.println("Usage: setReplicationDelayMs <min> <max>");
            return;
        }

        int min = parseInt(tokens.get(1), "min");
        int max = parseInt(tokens.get(2), "max");
        if (min < 0 || max < 0) {
            System.out.println("Delay values must be >= 0");
            return;
        }

        ClusterConfig current = clusterState.getClusterConfig();
        ClusterConfig updated = new ClusterConfig(
                current.replicationMode(),
                current.replicationFactor(),
                current.semiSyncAcks(),
                min,
                max
        );
        if (!applyClusterConfig(updated)) {
            return;
        }
        System.out.printf("Replication delay set to [%d, %d] ms%n", min, max);
    }

    private void put(List<String> tokens) {
        ParsedCommand parsed = parseWithOptions(tokens, 2);
        if (parsed == null) {
            System.out.println("Usage: put <key> <value> [--target <nodeId>] [--client <clientId>]");
            return;
        }

        String key = parsed.positionals.get(0);
        String value = String.join(" ", parsed.positionals.subList(1, parsed.positionals.size()));
        NodeEndpoint endpoint = resolveTarget(parsed.options.get("--target"));
        if (endpoint == null) {
            return;
        }
        String clientId = parsed.options.getOrDefault("--client", "cli");

        ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
                UUID.randomUUID().toString(),
                clientId,
                MessageType.CLIENT_PUT,
                key,
                value
        );
        sendAndPrint(endpoint, request);
    }

    private void get(List<String> tokens) {
        ParsedCommand parsed = parseWithOptions(tokens, 1);
        if (parsed == null) {
            System.out.println("Usage: get <key> [--target <nodeId>] [--client <clientId>]");
            return;
        }

        String key = parsed.positionals.get(0);
        NodeEndpoint endpoint = resolveTarget(parsed.options.get("--target"));
        if (endpoint == null) {
            return;
        }
        String clientId = parsed.options.getOrDefault("--client", "cli");

        ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
                UUID.randomUUID().toString(),
                clientId,
                MessageType.CLIENT_GET,
                key,
                null
        );
        sendAndPrint(endpoint, request);
    }

    private void dump(List<String> tokens) {
        ParsedCommand parsed = parseWithOptions(tokens, 0);
        if (parsed == null) {
            System.out.println("Usage: dump [--target <nodeId>]");
            return;
        }

        NodeEndpoint endpoint = resolveTarget(parsed.options.get("--target"));
        if (endpoint == null) {
            return;
        }

        ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
                UUID.randomUUID().toString(),
                parsed.options.getOrDefault("--client", "cli"),
                MessageType.CLIENT_DUMP,
                null,
                null
        );
        sendAndPrint(endpoint, request);
    }

    private void sendAndPrint(NodeEndpoint endpoint, ProtocolMessages.ClientRequest request) {
        try {
            ProtocolMessages.NodeResponse response = nodeClient.sendClientRequest(endpoint, request);
            printResponse(response);
        } catch (IOException e) {
            System.out.printf("Request failed for node %s: %s%n", endpoint.nodeId(), e.getMessage());
        }
    }

    private void printResponse(ProtocolMessages.NodeResponse response) {
        if (response == null) {
            System.out.println("No response received.");
            return;
        }

        if (response.status() == ResponseStatus.OK) {
            if (response.value() != null) {
                System.out.println("OK value=" + response.value());
            } else if (response.payload() != null && !response.payload().isEmpty()) {
                System.out.println("OK payload=" + response.payload());
            } else {
                System.out.println("OK");
            }
            return;
        }

        StringBuilder error = new StringBuilder("ERROR");
        if (response.errorCode() != null) {
            error.append(" ").append(response.errorCode().name());
        }
        if (response.errorMessage() != null) {
            error.append(": ").append(response.errorMessage());
        }
        if (response.leaderNodeId() != null) {
            error.append(" (leader=").append(response.leaderNodeId()).append(")");
        }
        System.out.println(error);
    }

    private NodeEndpoint resolveTarget(String targetNodeId) {
        String nodeId = targetNodeId;
        if (nodeId == null || nodeId.isBlank()) {
            nodeId = clusterState.getLeaderNodeId();
        }
        if (nodeId == null || nodeId.isBlank()) {
            System.out.println("No target node specified and leader is not set.");
            return null;
        }

        NodeEndpoint endpoint = clusterState.getMembersSnapshot().get(nodeId);
        if (endpoint == null) {
            System.out.println("Unknown node: " + nodeId + ". Use addNode/listNodes first.");
            return null;
        }
        return endpoint;
    }

    private boolean applyClusterConfig(ClusterConfig config) {
        int clusterSize = clusterState.size();
        if (clusterSize == 0) {
            System.out.println("No nodes in cluster. Use addNode first.");
            return false;
        }

        Optional<ValidationError> validationError = ProtocolValidator.validateClusterConfig(config, clusterSize);
        if (validationError.isPresent()) {
            System.out.println("Config error: " + validationError.get().message());
            return false;
        }

        clusterState.setClusterConfig(config);
        broadcastClusterUpdate();
        return true;
    }

    private void broadcastClusterUpdate() {
        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
        if (members.isEmpty()) {
            return;
        }

        ProtocolMessages.ClusterUpdate update = new ProtocolMessages.ClusterUpdate(
                clusterState.getLeaderNodeId(),
                members,
                clusterState.getClusterConfig()
        );
        Optional<ValidationError> validationError = ProtocolValidator.validateClusterUpdate(update);
        if (validationError.isPresent()) {
            System.out.println("CLUSTER_UPDATE validation error: " + validationError.get().message());
            return;
        }

        for (NodeEndpoint endpoint : members.values()) {
            String requestId = UUID.randomUUID().toString();
            try {
                ProtocolMessages.NodeResponse response = nodeClient.sendClusterUpdate(endpoint, requestId, update);
                if (response.status() != ResponseStatus.OK) {
                    System.out.printf(
                            "CLUSTER_UPDATE failed for %s: %s %s%n",
                            endpoint.nodeId(),
                            response.errorCode(),
                            response.errorMessage()
                    );
                }
            } catch (IOException e) {
                System.out.printf("CLUSTER_UPDATE delivery failed for %s: %s%n", endpoint.nodeId(), e.getMessage());
            }
        }
    }

    private ParsedCommand parseWithOptions(List<String> tokens, int minPositionals) {
        List<String> positionals = new ArrayList<String>();
        Map<String, String> options = new java.util.HashMap<String, String>();

        for (int i = 1; i < tokens.size(); i++) {
            String token = tokens.get(i);
            if (token.startsWith("--")) {
                if (i + 1 >= tokens.size()) {
                    return null;
                }
                options.put(token, tokens.get(++i));
            } else {
                positionals.add(token);
            }
        }

        if (positionals.size() < minPositionals) {
            return null;
        }
        return new ParsedCommand(positionals, options);
    }

    private int parseInt(String rawValue, String fieldName) {
        try {
            return Integer.parseInt(rawValue);
        } catch (NumberFormatException e) {
            System.out.println("Invalid " + fieldName + ": " + rawValue);
            return -1;
        }
    }

    private ReplicationMode parseReplicationMode(String rawMode) {
        String normalized = rawMode.trim().toLowerCase();
        switch (normalized) {
            case "async":
                return ReplicationMode.ASYNC;
            case "semi-sync":
                return ReplicationMode.SEMI_SYNC;
            case "sync":
                return ReplicationMode.SYNC;
            default:
                System.out.println("Unknown replication mode: " + rawMode);
                return null;
        }
    }

    private List<String> tokenize(String line) {
        List<String> tokens = new ArrayList<String>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        boolean escaping = false;

        for (int i = 0; i < line.length(); i++) {
            char ch = line.charAt(i);
            if (escaping) {
                current.append(ch);
                escaping = false;
                continue;
            }
            if (ch == '\\') {
                escaping = true;
                continue;
            }
            if (ch == '"') {
                inQuotes = !inQuotes;
                continue;
            }
            if (Character.isWhitespace(ch) && !inQuotes) {
                if (!current.isEmpty()) {
                    tokens.add(current.toString());
                    current.setLength(0);
                }
                continue;
            }
            current.append(ch);
        }

        if (!current.isEmpty()) {
            tokens.add(current.toString());
        }
        return tokens;
    }

    private void printHelp() {
        System.out.println("Commands:");
        System.out.println("  addNode <nodeId> <host> <port>");
        System.out.println("  removeNode <nodeId>");
        System.out.println("  listNodes");
        System.out.println("  setLeader <nodeId>");
        System.out.println("  setReplication async|semi-sync|sync");
        System.out.println("  setRF <int>");
        System.out.println("  setSemiSyncAcks <int>");
        System.out.println("  setReplicationDelayMs <min> <max>");
        System.out.println("  put <key> <value> [--target <nodeId>] [--client <clientId>]");
        System.out.println("  get <key> [--target <nodeId>] [--client <clientId>]");
        System.out.println("  dump [--target <nodeId>] [--client <clientId>]");
        System.out.println("  help");
        System.out.println("  exit");
    }

    private record ParsedCommand(List<String> positionals, Map<String, String> options) {
    }
}
