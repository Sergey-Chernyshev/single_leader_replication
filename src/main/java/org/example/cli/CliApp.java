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
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.example.protocol.ProtocolConstants;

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
            case "setmode":
                setMode(tokens);
                return true;
            case "settopology":
                setTopology(tokens);
                return true;
            case "setstarcenter":
                setStarCenter(tokens);
                return true;
            case "getall":
                getAll(tokens);
                return true;
            case "clusterdump":
                clusterDump();
                return true;
            case "sethomereplicas":
                setHomeReplicas(tokens);
                return true;
            case "setsparenodes":
                setSpareNodes(tokens);
                return true;
            case "setquorum":
                setQuorum(tokens);
                return true;
            case "setwritequorummode":
                setWriteQuorumMode(tokens);
                return true;
            case "dumphints":
                dumpHints(tokens);
                return true;
            case "runhintedhandoff":
                runHintedHandoff(tokens);
                return true;
            case "showmerkleroot":
                showMerkleRoot(tokens);
                return true;
            case "wipenodedata":
                wipeNodeData(tokens);
                return true;
            case "runantientropycluster":
                runAntiEntropyCluster();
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
        ClusterConfig config = clusterState.getClusterConfig();
        String leaderNodeId = clusterState.getLeaderNodeId();
        boolean isMulti = config != null && config.mode() == ProtocolConstants.ClusterMode.MULTI;
        Set<String> multiLeaders = isMulti && config.leaderNodeIds() != null ? config.leaderNodeIds() : Set.of();

        System.out.println("Cluster nodes:");
        for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
            NodeEndpoint endpoint = entry.getValue();
            String mark = "";
            if (isMulti) {
                mark = multiLeaders.contains(entry.getKey()) ? " [leader]" : " [follower]";
            } else {
                mark = entry.getKey().equals(leaderNodeId) ? " [leader]" : "";
            }
            System.out.printf("- %s %s:%d%s%n", endpoint.nodeId(), endpoint.host(), endpoint.port(), mark);
        }

        if (isMulti) {
            System.out.println("Mode: MULTI, Topology: " + config.topology()
                    + (config.starCenterId() != null ? ", Star center: " + config.starCenterId() : ""));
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
        ClusterConfig updated = current.withReplicationMode(mode).withSemiSyncAcks(semiSyncAcks);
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
        ClusterConfig updated = current.withReplicationFactor(rf);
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
        ClusterConfig updated = current.withSemiSyncAcks(acks);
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
        ClusterConfig updated = current.withDelays(min, max);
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

    private void setMode(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setMode single|multi|leaderless");
            return;
        }
        String rawMode = tokens.get(1).toUpperCase();
        ProtocolConstants.ClusterMode mode;
        try {
            mode = ProtocolConstants.ClusterMode.valueOf(rawMode);
        } catch (IllegalArgumentException e) {
            System.out.println("Unknown mode: " + tokens.get(1) + ". Use single, multi, or leaderless.");
            return;
        }

        ClusterConfig current = clusterState.getClusterConfig();
        ClusterConfig updated = current.withMode(mode);

        if (mode == ProtocolConstants.ClusterMode.MULTI && updated.leaderNodeIds().isEmpty()) {
            List<String> allNodes = new ArrayList<>(clusterState.getMembersSnapshot().keySet());
            Collections.sort(allNodes);
            Set<String> leaders = new LinkedHashSet<>();
            for (int i = 0; i < Math.min(4, allNodes.size()); i++) {
                leaders.add(allNodes.get(i));
            }
            updated = updated.withLeaderNodeIds(leaders);
            if (updated.topology() == null) {
                updated = updated.withTopology(ProtocolConstants.Topology.MESH);
            }
        }

        clusterState.setClusterConfig(updated);
        broadcastClusterUpdate();
        System.out.println("Mode set to: " + mode);
        if (mode == ProtocolConstants.ClusterMode.MULTI) {
            System.out.println("Leaders: " + updated.leaderNodeIds());
        }
    }

    private void setTopology(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setTopology mesh|ring|star");
            return;
        }
        String rawTopology = tokens.get(1).toUpperCase();
        ProtocolConstants.Topology topology;
        try {
            topology = ProtocolConstants.Topology.valueOf(rawTopology);
        } catch (IllegalArgumentException e) {
            System.out.println("Unknown topology: " + tokens.get(1));
            return;
        }

        ClusterConfig current = clusterState.getClusterConfig();
        clusterState.setClusterConfig(current.withTopology(topology));
        broadcastClusterUpdate();
        System.out.println("Topology set to: " + topology);
    }

    private void setStarCenter(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setStarCenter <nodeId>");
            return;
        }
        String centerId = tokens.get(1);
        if (!clusterState.hasNode(centerId)) {
            System.out.println("Unknown node: " + centerId);
            return;
        }
        ClusterConfig current = clusterState.getClusterConfig();
        clusterState.setClusterConfig(current.withStarCenter(centerId));
        broadcastClusterUpdate();
        System.out.println("Star center set to: " + centerId);
    }

    private void getAll(List<String> tokens) {
        if (tokens.size() < 2) {
            System.out.println("Usage: getAll <key>");
            return;
        }
        String key = tokens.get(1);
        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
        if (members.isEmpty()) {
            System.out.println("No nodes in cluster.");
            return;
        }

        System.out.println("getAll key=" + key + ":");
        for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
            NodeEndpoint endpoint = entry.getValue();
            try {
                ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
                        UUID.randomUUID().toString(), "cli", MessageType.CLIENT_GET, key, null
                );
                ProtocolMessages.NodeResponse response = nodeClient.sendClientRequest(endpoint, request);
                if (response.versionedPayload() != null && response.versionedPayload().containsKey(key)) {
                    Map<String, Object> vInfo = response.versionedPayload().get(key);
                    System.out.printf("  %s: value=%s lamport=%s nodeId=%s%n",
                            entry.getKey(), vInfo.get("value"), vInfo.get("lamport"), vInfo.get("nodeId"));
                } else {
                    System.out.printf("  %s: value=%s%n", entry.getKey(),
                            response.value() != null ? response.value() : "<null>");
                }
            } catch (IOException e) {
                System.out.printf("  %s: ERROR %s%n", entry.getKey(), e.getMessage());
            }
        }
    }

    private void clusterDump() {
        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
        if (members.isEmpty()) {
            System.out.println("No nodes in cluster.");
            return;
        }

        System.out.println("clusterDump:");
        for (Map.Entry<String, NodeEndpoint> entry : members.entrySet()) {
            NodeEndpoint endpoint = entry.getValue();
            try {
                ProtocolMessages.ClientRequest request = ProtocolMessages.ClientRequest.dump(
                        UUID.randomUUID().toString(), "cli"
                );
                ProtocolMessages.NodeResponse response = nodeClient.sendClientRequest(endpoint, request);
                System.out.printf("  %s:", entry.getKey());
                if (response.versionedPayload() != null && !response.versionedPayload().isEmpty()) {
                    for (var kv : response.versionedPayload().entrySet()) {
                        System.out.printf(" %s=%s(L:%s,N:%s)",
                                kv.getKey(), kv.getValue().get("value"),
                                kv.getValue().get("lamport"), kv.getValue().get("nodeId"));
                    }
                } else if (response.payload() != null && !response.payload().isEmpty()) {
                    System.out.print(" " + response.payload());
                } else {
                    System.out.print(" <empty>");
                }
                System.out.println();
            } catch (IOException e) {
                System.out.printf("  %s: ERROR %s%n", entry.getKey(), e.getMessage());
            }
        }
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
        if (members.isEmpty()) return;

        ClusterConfig config = clusterState.getClusterConfig();
        String leaderNodeId = clusterState.getLeaderNodeId();
        if (config.mode() == ProtocolConstants.ClusterMode.MULTI && config.leaderNodeIds() != null
                && !config.leaderNodeIds().isEmpty()) {
            leaderNodeId = config.leaderNodeIds().iterator().next();
        }
        if (leaderNodeId == null && !members.isEmpty()) {
            leaderNodeId = members.keySet().iterator().next();
        }

        ProtocolMessages.ClusterUpdate update = new ProtocolMessages.ClusterUpdate(leaderNodeId, members, config);

        if (config.mode() != ProtocolConstants.ClusterMode.MULTI
                && config.mode() != ProtocolConstants.ClusterMode.LEADERLESS) {
            Optional<ValidationError> validationError = ProtocolValidator.validateClusterUpdate(update);
            if (validationError.isPresent()) {
                System.out.println("CLUSTER_UPDATE validation error: " + validationError.get().message());
                return;
            }
        }

        for (NodeEndpoint endpoint : members.values()) {
            String requestId = UUID.randomUUID().toString();
            try {
                ProtocolMessages.NodeResponse response = nodeClient.sendClusterUpdate(endpoint, requestId, update);
                if (response.status() != ResponseStatus.OK) {
                    System.out.printf("CLUSTER_UPDATE failed for %s: %s %s%n",
                            endpoint.nodeId(), response.errorCode(), response.errorMessage());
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

    // ---- Leaderless mode commands ----

    private void setHomeReplicas(List<String> tokens) {
        if (tokens.size() != 6) {
            System.out.println("Usage: setHomeReplicas <id1> <id2> <id3> <id4> <id5>");
            return;
        }
        Set<String> homeReplicas = new LinkedHashSet<>();
        for (int i = 1; i <= 5; i++) homeReplicas.add(tokens.get(i));
        if (homeReplicas.size() != 5) {
            System.out.println("Must specify 5 distinct home replica IDs");
            return;
        }
        ClusterConfig current = clusterState.getClusterConfig();
        clusterState.setClusterConfig(current.withHomeReplicas(homeReplicas));
        broadcastClusterUpdate();
        System.out.println("Home replicas set to: " + homeReplicas);
    }

    private void setSpareNodes(List<String> tokens) {
        if (tokens.size() != 3) {
            System.out.println("Usage: setSpareNodes <id1> <id2>");
            return;
        }
        Set<String> spareNodes = new LinkedHashSet<>();
        spareNodes.add(tokens.get(1));
        spareNodes.add(tokens.get(2));
        ClusterConfig current = clusterState.getClusterConfig();
        clusterState.setClusterConfig(current.withSpareNodes(spareNodes));
        broadcastClusterUpdate();
        System.out.println("Spare nodes set to: " + spareNodes);
    }

    private void setQuorum(List<String> tokens) {
        if (tokens.size() != 3) {
            System.out.println("Usage: setQuorum <W> <R>");
            return;
        }
        int w = parseInt(tokens.get(1), "W");
        int r = parseInt(tokens.get(2), "R");
        if (w < 1 || w > 5 || r < 1 || r > 5) {
            System.out.println("W and R must be in range [1, 5]");
            return;
        }
        if (w + r <= 5) {
            System.out.println("INVALID_CONFIG: W + R must be > 5 (N=5)");
            return;
        }
        ClusterConfig current = clusterState.getClusterConfig();
        clusterState.setClusterConfig(current.withQuorum(w, r));
        broadcastClusterUpdate();
        System.out.printf("Quorum set to W=%d R=%d%n", w, r);
    }

    private void setWriteQuorumMode(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: setWriteQuorumMode strict|sloppy");
            return;
        }
        String raw = tokens.get(1).toUpperCase();
        ProtocolConstants.WriteQuorumMode mode;
        try {
            mode = ProtocolConstants.WriteQuorumMode.valueOf(raw);
        } catch (IllegalArgumentException e) {
            System.out.println("Unknown write quorum mode: " + tokens.get(1));
            return;
        }
        ClusterConfig current = clusterState.getClusterConfig();
        clusterState.setClusterConfig(current.withWriteQuorumMode(mode));
        broadcastClusterUpdate();
        System.out.println("Write quorum mode set to: " + mode);
    }

    private void dumpHints(List<String> tokens) {
        ParsedCommand parsed = parseWithOptions(tokens, 0);
        if (parsed == null) {
            System.out.println("Usage: dumpHints [--target <nodeId>]");
            return;
        }
        NodeEndpoint endpoint = resolveTarget(parsed.options.get("--target"));
        if (endpoint == null) return;

        ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
            UUID.randomUUID().toString(), "cli",
            MessageType.CLIENT_DUMP_HINTS, null, null
        );
        sendAndPrint(endpoint, request);
    }

    private void runHintedHandoff(List<String> tokens) {
        ParsedCommand parsed = parseWithOptions(tokens, 0);
        if (parsed == null) {
            System.out.println("Usage: runHintedHandoff [--target <nodeId>]");
            return;
        }
        String targetId = parsed.options.get("--target");

        // If no target specified, send to ALL nodes
        if (targetId == null || targetId.isBlank()) {
            Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();
            for (NodeEndpoint ep : members.values()) {
                try {
                    sendGenericMessage(ep, "RUN_HINTED_HANDOFF");
                    System.out.printf("  %s: hinted handoff triggered%n", ep.nodeId());
                } catch (IOException e) {
                    System.out.printf("  %s: ERROR %s%n", ep.nodeId(), e.getMessage());
                }
            }
            return;
        }

        NodeEndpoint endpoint = resolveTarget(targetId);
        if (endpoint == null) return;
        try {
            ProtocolMessages.NodeResponse response = sendGenericMessage(endpoint, "RUN_HINTED_HANDOFF");
            printResponse(response);
        } catch (IOException e) {
            System.out.println("Error: " + e.getMessage());
        }
    }

    private void showMerkleRoot(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: showMerkleRoot <nodeId>");
            return;
        }
        NodeEndpoint endpoint = resolveTarget(tokens.get(1));
        if (endpoint == null) return;
        try {
            ProtocolMessages.NodeResponse response = sendGenericMessage(endpoint, "MERKLE_ROOT_REQUEST");
            if (response.status() == ResponseStatus.OK) {
                System.out.printf("Merkle root for %s: %s%n", tokens.get(1),
                    response.value() != null ? response.value() : "<empty>");
            } else {
                printResponse(response);
            }
        } catch (IOException e) {
            System.out.printf("Error for %s: %s%n", tokens.get(1), e.getMessage());
        }
    }

    private void wipeNodeData(List<String> tokens) {
        if (tokens.size() != 2) {
            System.out.println("Usage: wipeNodeData <nodeId>");
            return;
        }
        NodeEndpoint endpoint = resolveTarget(tokens.get(1));
        if (endpoint == null) return;
        try {
            ProtocolMessages.NodeResponse response = sendGenericMessage(endpoint, "WIPE_DATA");
            if (response.status() == ResponseStatus.OK) {
                System.out.println("Data wiped for node: " + tokens.get(1));
            } else {
                printResponse(response);
            }
        } catch (IOException e) {
            System.out.printf("Error: %s%n", e.getMessage());
        }
    }

    private void runAntiEntropyCluster() {
        ClusterConfig config = clusterState.getClusterConfig();
        Set<String> homeReplicas = config.homeReplicaIds();
        if (homeReplicas == null || homeReplicas.isEmpty()) {
            System.out.println("No home replicas configured.");
            return;
        }

        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();

        // Step 1: Collect Merkle roots from all home replicas
        System.out.println("Step 1: Collecting Merkle roots from home replicas...");
        Map<String, String> roots = new LinkedHashMap<>();
        for (String nodeId : homeReplicas) {
            NodeEndpoint ep = members.get(nodeId);
            if (ep == null) { System.out.printf("  %s: not in cluster%n", nodeId); continue; }
            try {
                ProtocolMessages.NodeResponse resp = sendGenericMessage(ep, "MERKLE_ROOT_REQUEST");
                roots.put(nodeId, resp.value());
                System.out.printf("  %s: root=%s%n", nodeId, resp.value());
            } catch (IOException e) {
                System.out.printf("  %s: ERROR %s%n", nodeId, e.getMessage());
            }
        }

        // Step 2: Check if all roots match
        if (roots.values().stream().distinct().count() <= 1) {
            System.out.println("All home replicas are in sync!");
            return;
        }
        System.out.println("Differences detected. Running anti-entropy...");

        // Step 3: For each pair with different roots, exchange via MERKLE_DIFF_REQUEST
        List<String> nodeList = new ArrayList<>(roots.keySet());
        for (int i = 0; i < nodeList.size(); i++) {
            for (int j = i + 1; j < nodeList.size(); j++) {
                String nodeA = nodeList.get(i);
                String nodeB = nodeList.get(j);
                if (roots.get(nodeA) != null && roots.get(nodeA).equals(roots.get(nodeB))) continue;

                System.out.printf("Syncing %s <-> %s...%n", nodeA, nodeB);
                NodeEndpoint epA = members.get(nodeA);
                NodeEndpoint epB = members.get(nodeB);

                try {
                    // Get leaf hashes from A
                    ProtocolMessages.NodeResponse respA = sendGenericMessage(epA, "MERKLE_DIFF_REQUEST");
                    Map<String, Map<String, Object>> leafHashesA = respA.versionedPayload();

                    // Send A's leaf hashes to B so B can compute diff and return records
                    if (leafHashesA != null) {
                        Map<String, Object> diffPayload = new LinkedHashMap<>();
                        diffPayload.put("requestId", UUID.randomUUID().toString());
                        diffPayload.put("type", "MERKLE_DIFF_REQUEST");
                        diffPayload.put("senderNodeId", nodeA);
                        diffPayload.put("leafHashes", leafHashesA);
                        ProtocolMessages.NodeResponse diffResp = sendGenericMessageWithPayload(epB, diffPayload);
                        // B returns records for differing buckets — transfer them to A
                        if (diffResp.versionedPayload() != null && !diffResp.versionedPayload().isEmpty()) {
                            Map<String, Object> transferPayload = new LinkedHashMap<>();
                            transferPayload.put("requestId", UUID.randomUUID().toString());
                            transferPayload.put("type", "MERKLE_RECORDS_TRANSFER");
                            transferPayload.put("senderNodeId", nodeB);
                            transferPayload.put("records", diffResp.versionedPayload());
                            sendGenericMessageWithPayload(epA, transferPayload);
                        }
                    }

                    // Get leaf hashes from B
                    ProtocolMessages.NodeResponse respB = sendGenericMessage(epB, "MERKLE_DIFF_REQUEST");
                    Map<String, Map<String, Object>> leafHashesB = respB.versionedPayload();

                    // Send B's leaf hashes to A so A can compute diff and return records
                    if (leafHashesB != null) {
                        Map<String, Object> diffPayload = new LinkedHashMap<>();
                        diffPayload.put("requestId", UUID.randomUUID().toString());
                        diffPayload.put("type", "MERKLE_DIFF_REQUEST");
                        diffPayload.put("senderNodeId", nodeB);
                        diffPayload.put("leafHashes", leafHashesB);
                        ProtocolMessages.NodeResponse diffResp = sendGenericMessageWithPayload(epA, diffPayload);
                        // A returns records for differing buckets — transfer them to B
                        if (diffResp.versionedPayload() != null && !diffResp.versionedPayload().isEmpty()) {
                            Map<String, Object> transferPayload = new LinkedHashMap<>();
                            transferPayload.put("requestId", UUID.randomUUID().toString());
                            transferPayload.put("type", "MERKLE_RECORDS_TRANSFER");
                            transferPayload.put("senderNodeId", nodeA);
                            transferPayload.put("records", diffResp.versionedPayload());
                            sendGenericMessageWithPayload(epB, transferPayload);
                        }
                    }

                    System.out.printf("  %s <-> %s: sync complete%n", nodeA, nodeB);
                } catch (Exception e) {
                    System.out.printf("  Error syncing %s <-> %s: %s%n", nodeA, nodeB, e.getMessage());
                }
            }
        }

        System.out.println("Anti-entropy pass complete. Run showMerkleRoot to verify.");
    }

    // ---- Generic message helpers for leaderless protocol ----

    private ProtocolMessages.NodeResponse sendGenericMessage(NodeEndpoint target, String messageType) throws IOException {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", UUID.randomUUID().toString());
        payload.put("type", messageType);
        payload.put("senderNodeId", "cli");
        return exchangeRaw(target, payload);
    }

    private ProtocolMessages.NodeResponse sendGenericMessageWithPayload(NodeEndpoint target, Map<String, Object> payload) throws IOException {
        return exchangeRaw(target, payload);
    }

    private ProtocolMessages.NodeResponse exchangeRaw(NodeEndpoint target, Object payload) throws IOException {
        JsonLineCodec codec = new JsonLineCodec();
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(target.host(), target.port()), 2000);
            socket.setSoTimeout(30000);
            try (
                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))
            ) {
                writer.write(codec.toJsonLine(payload));
                writer.flush();
                String line = reader.readLine();
                if (line == null) throw new IOException("Empty response from " + target.nodeId());
                return codec.parseNodeResponse(line);
            }
        }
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
        System.out.println("  setMode single|multi|leaderless");
        System.out.println("  setTopology mesh|ring|star");
        System.out.println("  setStarCenter <nodeId>");
        System.out.println("  getAll <key>");
        System.out.println("  clusterDump");
        System.out.println("  -- Leaderless mode --");
        System.out.println("  setHomeReplicas <id1> <id2> <id3> <id4> <id5>");
        System.out.println("  setSpareNodes <id1> <id2>");
        System.out.println("  setQuorum <W> <R>                    (W+R must be > 5)");
        System.out.println("  setWriteQuorumMode strict|sloppy");
        System.out.println("  dumpHints [--target <nodeId>]");
        System.out.println("  runHintedHandoff [--target <nodeId>]");
        System.out.println("  showMerkleRoot <nodeId>");
        System.out.println("  wipeNodeData <nodeId>");
        System.out.println("  runAntiEntropyCluster");
        System.out.println("  help");
        System.out.println("  exit");
    }

    private record ParsedCommand(List<String> positionals, Map<String, String> options) {
    }
}
