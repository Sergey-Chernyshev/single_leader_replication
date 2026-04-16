package org.example.node;

import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.node.network.NodeTcpServer;
import org.example.node.storage.HintStore;
import org.example.node.storage.LamportClock;
import org.example.node.storage.LeaderlessStore;
import org.example.node.storage.VersionedKeyValueStore;
import org.example.replication.DefaultReplicationCoordinator;
import org.example.replication.LeaderlessReplicationCoordinator;
import org.example.replication.MultiLeaderReplicationCoordinator;

import java.net.BindException;
import java.io.IOException;

public class NodeApp {
    public void run(String[] args) {
        NodeRuntimeConfig config = NodeRuntimeConfig.fromArgs(args);

        ClusterState clusterState = new ClusterState();
        clusterState.addNode(new NodeEndpoint(config.nodeId(), config.host(), config.port()));
        clusterState.setLeaderNodeId(config.leaderNodeId());
        VersionedKeyValueStore versionedKeyValueStore = new VersionedKeyValueStore();
        LamportClock lamportClock = new LamportClock();
        JsonLineCodec codec = new JsonLineCodec();
        DefaultReplicationCoordinator replicationCoordinator = new DefaultReplicationCoordinator(
                config.nodeId(),
                clusterState,
                versionedKeyValueStore,
                codec
        );

        MultiLeaderReplicationCoordinator multiLeaderCoordinator = new MultiLeaderReplicationCoordinator(
                config.nodeId(), clusterState, versionedKeyValueStore, lamportClock, codec
        );

        LeaderlessStore leaderlessStore = new LeaderlessStore();
        HintStore hintStore = new HintStore();
        LeaderlessReplicationCoordinator leaderlessCoordinator = new LeaderlessReplicationCoordinator(
                config.nodeId(), clusterState, leaderlessStore, hintStore, lamportClock, codec
        );

        NodeRequestHandler requestHandler = new NodeRequestHandler(
                config.nodeId(),
                clusterState,
                versionedKeyValueStore,
                replicationCoordinator
        );
        requestHandler.setMultiLeaderCoordinator(multiLeaderCoordinator);
        requestHandler.setVersionedStore(versionedKeyValueStore);
        requestHandler.setLeaderlessCoordinator(leaderlessCoordinator);
        requestHandler.setLeaderlessStore(leaderlessStore);
        requestHandler.setHintStore(hintStore);
        NodeTcpServer tcpServer = new NodeTcpServer(config.host(), config.port(), codec, requestHandler);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            tcpServer.stop();
            replicationCoordinator.shutdown();
            multiLeaderCoordinator.shutdown();
            leaderlessCoordinator.shutdown();
        }));

        System.out.printf(
                "Node starting: nodeId=%s host=%s port=%d leader=%s%n",
                config.nodeId(),
                config.host(),
                config.port(),
                config.leaderNodeId()
        );

        try {
            tcpServer.start();
        } catch (BindException e) {
            replicationCoordinator.shutdown();
            throw new IllegalStateException(
                    String.format(
                            "Failed to start node TCP server on %s:%d: address already in use. " +
                                    "Use another --port (e.g. %d).",
                            config.host(),
                            config.port(),
                            config.port() + 1
                    ),
                    e
            );
        } catch (IOException e) {
            replicationCoordinator.shutdown();
            throw new IllegalStateException("Failed to start node TCP server: " + e.getMessage(), e);
        }
    }

    private record NodeRuntimeConfig(String nodeId, String host, int port, String leaderNodeId) {
        static NodeRuntimeConfig fromArgs(String[] args) {
            String nodeId = "node-1";
            String host = "127.0.0.1";
            int port = 8001;
            String leaderNodeId = null;

            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--nodeId":
                        nodeId = requireValue(args, ++i, "--nodeId");
                        break;
                    case "--host":
                        host = requireValue(args, ++i, "--host");
                        break;
                    case "--port":
                        port = parsePort(requireValue(args, ++i, "--port"));
                        break;
                    case "--leaderId":
                        leaderNodeId = requireValue(args, ++i, "--leaderId");
                        break;
                    default:
                        throw new IllegalArgumentException("Unknown node argument: " + arg);
                }
            }

            if (leaderNodeId == null || leaderNodeId.isBlank()) {
                leaderNodeId = nodeId;
            }
            return new NodeRuntimeConfig(nodeId, host, port, leaderNodeId);
        }

        private static String requireValue(String[] args, int index, String argumentName) {
            if (index >= args.length) {
                throw new IllegalArgumentException("Missing value for argument " + argumentName);
            }
            return args[index];
        }

        private static int parsePort(String rawPort) {
            try {
                int value = Integer.parseInt(rawPort);
                if (value < 1 || value > 65535) {
                    throw new IllegalArgumentException("Port must be in range [1, 65535]");
                }
                return value;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid port: " + rawPort, e);
            }
        }
    }
}
