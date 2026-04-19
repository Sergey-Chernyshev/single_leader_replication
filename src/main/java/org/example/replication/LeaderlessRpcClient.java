package org.example.replication;

import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.ResponseStatus;
import org.example.protocol.model.ProtocolMessages;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class LeaderlessRpcClient {
    private final JsonLineCodec codec;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;

    public LeaderlessRpcClient(JsonLineCodec codec, int connectTimeoutMs, int readTimeoutMs) {
        this.codec = codec;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    public boolean sendReplicationWrite(NodeEndpoint target, String operationId, String key,
                                        String value, long lamport, String versionNodeId,
                                        String coordinatorNodeId, boolean isHint,
                                        String intendedHomeNodeId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", operationId);
        payload.put("type", MessageType.REPL_WRITE.name());
        payload.put("operationId", operationId);
        payload.put("key", key);
        payload.put("value", value);
        Map<String, Object> version = new LinkedHashMap<>();
        version.put("lamport", lamport);
        version.put("nodeId", versionNodeId);
        payload.put("version", version);
        payload.put("coordinatorNodeId", coordinatorNodeId);
        payload.put("isHint", isHint);
        if (intendedHomeNodeId != null) {
            payload.put("intendedHomeNodeId", intendedHomeNodeId);
        }

        try {
            ProtocolMessages.NodeResponse response = exchange(target, payload);
            return response.status() == ResponseStatus.OK;
        } catch (IOException e) {
            return false;
        }
    }

    public ProtocolMessages.NodeResponse sendReadQuery(NodeEndpoint target, String key,
                                                        String fromNodeId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", UUID.randomUUID().toString());
        payload.put("type", MessageType.READ_QUERY.name());
        payload.put("key", key);
        payload.put("fromNodeId", fromNodeId);

        try {
            return exchange(target, payload);
        } catch (IOException e) {
            return null;
        }
    }

    public boolean sendHintedHandoffTransfer(NodeEndpoint target, String operationId,
                                              String key, String value, long lamport,
                                              String versionNodeId, String intendedHomeNodeId,
                                              String fromSpareNodeId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", operationId);
        payload.put("type", MessageType.HINTED_HANDOFF_TRANSFER.name());
        payload.put("operationId", operationId);
        payload.put("key", key);
        payload.put("value", value);
        Map<String, Object> version = new LinkedHashMap<>();
        version.put("lamport", lamport);
        version.put("nodeId", versionNodeId);
        payload.put("version", version);
        payload.put("intendedHomeNodeId", intendedHomeNodeId);
        payload.put("fromSpareNodeId", fromSpareNodeId);

        try {
            ProtocolMessages.NodeResponse response = exchange(target, payload);
            return response.status() == ResponseStatus.OK;
        } catch (IOException e) {
            return false;
        }
    }

    public ProtocolMessages.NodeResponse sendMerkleRootRequest(NodeEndpoint target,
                                                                String senderNodeId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", UUID.randomUUID().toString());
        payload.put("type", MessageType.MERKLE_ROOT_REQUEST.name());
        payload.put("senderNodeId", senderNodeId);

        try {
            return exchange(target, payload);
        } catch (IOException e) {
            return null;
        }
    }

    public ProtocolMessages.NodeResponse sendMerkleDiffRequest(NodeEndpoint target,
                                                                String senderNodeId,
                                                                Map<Integer, String> leafHashes) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", UUID.randomUUID().toString());
        payload.put("type", MessageType.MERKLE_DIFF_REQUEST.name());
        payload.put("senderNodeId", senderNodeId);
        // Convert Integer keys to String keys for JSON serialization
        Map<String, String> leafHashesStr = new LinkedHashMap<>();
        for (Map.Entry<Integer, String> entry : leafHashes.entrySet()) {
            leafHashesStr.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        payload.put("leafHashes", leafHashesStr);

        try {
            return exchange(target, payload);
        } catch (IOException e) {
            return null;
        }
    }

    public boolean sendMerkleRecordsTransfer(NodeEndpoint target, String fromNodeId,
                                              List<Map<String, Object>> records) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", UUID.randomUUID().toString());
        payload.put("type", MessageType.MERKLE_RECORDS_TRANSFER.name());
        payload.put("fromNodeId", fromNodeId);
        payload.put("records", records);

        try {
            ProtocolMessages.NodeResponse response = exchange(target, payload);
            return response.status() == ResponseStatus.OK;
        } catch (IOException e) {
            return false;
        }
    }

    public ProtocolMessages.NodeResponse sendWipeData(NodeEndpoint target) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", UUID.randomUUID().toString());
        payload.put("type", MessageType.WIPE_DATA.name());

        try {
            return exchange(target, payload);
        } catch (IOException e) {
            return null;
        }
    }

    public ProtocolMessages.NodeResponse sendRunHintedHandoff(NodeEndpoint target) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", UUID.randomUUID().toString());
        payload.put("type", MessageType.RUN_HINTED_HANDOFF.name());

        try {
            return exchange(target, payload);
        } catch (IOException e) {
            return null;
        }
    }

    private ProtocolMessages.NodeResponse exchange(NodeEndpoint target, Object payload) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(target.host(), target.port()), connectTimeoutMs);
            socket.setSoTimeout(readTimeoutMs);

            try (
                    BufferedWriter writer = new BufferedWriter(
                            new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8)
                    );
                    BufferedReader reader = new BufferedReader(
                            new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8)
                    )
            ) {
                writer.write(codec.toJsonLine(payload));
                writer.flush();

                String line = reader.readLine();
                if (line == null) {
                    throw new IOException("Empty response from node " + target.nodeId());
                }
                return codec.parseNodeResponse(line);
            }
        }
    }
}
