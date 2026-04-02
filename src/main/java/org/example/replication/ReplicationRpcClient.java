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
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

public class ReplicationRpcClient {
    private final JsonLineCodec codec;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;
    private Duration time = Duration.ofSeconds(1000);

    public ReplicationRpcClient(JsonLineCodec codec, int connectTimeoutMs, int readTimeoutMs) {
        this.codec = codec;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    public boolean sendReplicationPut(NodeEndpoint target, ProtocolMessages.ReplicationEvent event) {
        Map<String, Object> payload = new LinkedHashMap<String, Object>();
        payload.put("requestId", event.operationId());
        payload.put("type", MessageType.REPL_PUT.name());
        payload.put("operationId", event.operationId());
        payload.put("originNodeId", event.originNodeId());
        payload.put("operationType", event.operationType().name());
        payload.put("key", event.key());
        payload.put("value", event.value());

        try {

            ProtocolMessages.NodeResponse response = exchange(target, payload);
            return response.status() == ResponseStatus.OK;
        } catch (IOException e) {
            return false;
        }
    }

    public boolean sendMultiLeaderReplicationPut(
            NodeEndpoint target,
            ProtocolMessages.ReplicationEvent event,
            String sourceNodeId
    ) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", event.operationId());
        payload.put("type", MessageType.REPL_PUT.name());
        payload.put("operationId", event.operationId());
        payload.put("originNodeId", event.originNodeId());
        payload.put("sourceNodeId", sourceNodeId);
        payload.put("operationType", event.operationType().name());
        payload.put("key", event.key());
        payload.put("value", event.value());
        if (event.version() != null) {
            Map<String, Object> version = new LinkedHashMap<>();
            version.put("lamport", event.version().lamport());
            version.put("nodeId", event.version().nodeId());
            payload.put("version", version);
        }

        try {
            ProtocolMessages.NodeResponse response = exchange(target, payload);
            return response.status() == ResponseStatus.OK;
        } catch (IOException e) {
            return false;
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
