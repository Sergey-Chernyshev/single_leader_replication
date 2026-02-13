package org.example.cli;

import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.protocol.ProtocolConstants.MessageType;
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
import java.util.Map;

public class CliNodeClient {
    private static final int CONNECT_TIMEOUT_MS = 2_000;
    private static final int READ_TIMEOUT_MS = 20_500;

    private final JsonLineCodec codec;

    public CliNodeClient(JsonLineCodec codec) {
        this.codec = codec;
    }

    public ProtocolMessages.NodeResponse sendClientRequest(
            NodeEndpoint target,
            ProtocolMessages.ClientRequest request
    ) throws IOException {
        Map<String, Object> payload = new LinkedHashMap<String, Object>();
        payload.put("requestId", request.requestId());
        payload.put("clientId", request.clientId());
        payload.put("type", request.type().name());
        payload.put("key", request.key());
        payload.put("value", request.value());
        return exchange(target, payload);
    }

    public ProtocolMessages.NodeResponse sendClusterUpdate(
            NodeEndpoint target,
            String requestId,
            ProtocolMessages.ClusterUpdate clusterUpdate
    ) throws IOException {
        Map<String, Object> payload = new LinkedHashMap<String, Object>();
        payload.put("requestId", requestId);
        payload.put("type", MessageType.CLUSTER_UPDATE.name());
        payload.put("leaderNodeId", clusterUpdate.leaderNodeId());
        payload.put("members", clusterUpdate.members());
        payload.put("clusterConfig", clusterUpdate.clusterConfig());
        return exchange(target, payload);
    }

    private ProtocolMessages.NodeResponse exchange(NodeEndpoint target, Object payload) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(target.host(), target.port()), CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(READ_TIMEOUT_MS);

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
