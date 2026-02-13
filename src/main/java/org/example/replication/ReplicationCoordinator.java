package org.example.replication;

import org.example.cluster.ClusterState;
import org.example.protocol.model.ProtocolMessages;

public interface ReplicationCoordinator {
    ProtocolMessages.NodeResponse handleClientPut(
            ProtocolMessages.ClientRequest request,
            ClusterState clusterState
    );

    void handleReplicationAck(ProtocolMessages.ReplicationAck ack);

    void handleClusterUpdate(ProtocolMessages.ClusterUpdate update);

    void shutdown();
}
