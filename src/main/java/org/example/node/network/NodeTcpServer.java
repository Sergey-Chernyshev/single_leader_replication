package org.example.node.network;

import com.fasterxml.jackson.databind.JsonNode;
import org.example.node.NodeRequestHandler;
import org.example.protocol.ProtocolConstants.ErrorCode;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.model.ProtocolMessages;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public class NodeTcpServer {
    private final String host;
    private final int port;
    private final JsonLineCodec codec;
    private final NodeRequestHandler requestHandler;
    private final ExecutorService clientExecutor = Executors.newCachedThreadPool();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private ServerSocket serverSocket;

    public NodeTcpServer(String host, int port, JsonLineCodec codec, NodeRequestHandler requestHandler) {
        this.host = host;
        this.port = port;
        this.codec = codec;
        this.requestHandler = requestHandler;
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException("Node TCP server is already running");
        }

        try {
            serverSocket = new ServerSocket();
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(host, port));
            System.out.printf("TCP server listening on %s:%d%n", host, port);
            while (running.get()) {
                Socket clientSocket = serverSocket.accept();
                clientExecutor.submit(() -> handleClient(clientSocket));
            }
        } catch (SocketException e) {
            if (running.get()) {
                throw e;
            }
        } finally {
            stop();
        }
    }

    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }

        if (serverSocket != null && !serverSocket.isClosed()) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
                // Best effort shutdown.
            }
        }
        clientExecutor.shutdownNow();
    }

    private void handleClient(Socket clientSocket) {
        try (
                Socket socket = clientSocket;
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8)
                );
                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8)
                )
        ) {
            String line;
            while ((line = reader.readLine()) != null) {
                ProtocolMessages.NodeResponse response = handleLine(line);
                writer.write(codec.toJsonLine(response));
                writer.flush();
            }
        } catch (IOException e) {
            // Client disconnected or stream closed.
        }
    }

    private ProtocolMessages.NodeResponse handleLine(String line) {
        String requestId = codec.tryExtractRequestId(line);
        try {
            JsonNode root = codec.parseTree(line);
            requestId = codec.readText(root, "requestId");

            MessageType messageType = codec.readMessageType(root);
            if (isClientMessage(messageType)) {
                ProtocolMessages.ClientRequest request = codec.toClientRequest(root, messageType);
                return requestHandler.handleClientRequest(request);
            }
            if (messageType == MessageType.CLUSTER_UPDATE) {
                ProtocolMessages.ClusterUpdate update = codec.toClusterUpdate(root);
                return requestHandler.handleClusterUpdate(requestId, update);
            }
            if (messageType == MessageType.REPL_PUT) {
                ProtocolMessages.ReplicationEvent event = codec.toReplicationEvent(root);
                String responseRequestId = requestId != null ? requestId : event.operationId();
                return requestHandler.handleReplicationEvent(responseRequestId, event);
            }
            if (messageType == MessageType.REPL_ACK) {
                ProtocolMessages.ReplicationAck ack = codec.toReplicationAck(root);
                requestHandler.handleReplicationAck(ack);
                String responseRequestId = requestId != null ? requestId : ack.operationId();
                return ProtocolMessages.NodeResponse.ok(responseRequestId);
            }

            if (messageType == MessageType.REPL_WRITE) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }
            if (messageType == MessageType.READ_QUERY) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }
            if (messageType == MessageType.HINTED_HANDOFF_TRANSFER) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }
            if (messageType == MessageType.RUN_HINTED_HANDOFF) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }
            if (messageType == MessageType.MERKLE_ROOT_REQUEST) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }
            if (messageType == MessageType.MERKLE_DIFF_REQUEST) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }
            if (messageType == MessageType.MERKLE_RECORDS_TRANSFER) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }
            if (messageType == MessageType.WIPE_DATA) {
                return requestHandler.handleLeaderlessMessage(messageType, root, requestId);
            }

            return ProtocolMessages.NodeResponse.error(
                    requestId,
                    ErrorCode.BAD_REQUEST,
                    "Unsupported message type for this stage: " + messageType
            );
        } catch (IllegalArgumentException e) {
            return ProtocolMessages.NodeResponse.error(requestId, ErrorCode.BAD_REQUEST, e.getMessage());
        } catch (Exception e) {
            return ProtocolMessages.NodeResponse.error(requestId, ErrorCode.TIMEOUT, "Internal node error: " + e.getMessage());
        }
    }

    private boolean isClientMessage(MessageType type) {
        return type == MessageType.CLIENT_PUT
                || type == MessageType.CLIENT_GET
                || type == MessageType.CLIENT_DUMP
                || type == MessageType.CLIENT_DUMP_HINTS;
    }
}
