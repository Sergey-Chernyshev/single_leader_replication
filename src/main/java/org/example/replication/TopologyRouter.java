package org.example.replication;

import org.example.cluster.ClusterState;
import org.example.cluster.NodeEndpoint;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants.Topology;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class TopologyRouter {

    /**
     * Returns the list of nodeIds to send a REPL_PUT to.
     *
     * @param clusterState  current cluster state
     * @param localNodeId   this node's ID
     * @param sourceNodeId  the node that sent us this message (null if we originated it)
     * @param isOrigin      true if this node originated the write (local PUT)
     */
    public List<String> getReplicationTargets(
            ClusterState clusterState,
            String localNodeId,
            String sourceNodeId,
            boolean isOrigin
    ) {
        ClusterConfig config = clusterState.getClusterConfig();
        if (config == null) return Collections.emptyList();

        Topology topology = config.topology();
        if (topology == null) topology = Topology.MESH;

        Map<String, NodeEndpoint> members = clusterState.getMembersSnapshot();

        return switch (topology) {
            case MESH -> meshTargets(members, localNodeId, isOrigin);
            case RING -> ringTargets(members, localNodeId);
            case STAR -> starTargets(members, localNodeId, config.starCenterId(), isOrigin);
        };
    }

    // --- MESH: origin sends to ALL others; non-origin does NOT forward ---
    private List<String> meshTargets(Map<String, NodeEndpoint> members, String localNodeId, boolean isOrigin) {
        if (!isOrigin) {
            return Collections.emptyList();
        }
        List<String> targets = new ArrayList<>();
        for (String nodeId : members.keySet()) {
            if (!nodeId.equals(localNodeId)) {
                targets.add(nodeId);
            }
        }
        return targets;
    }

    // --- RING: forward to next node in sorted ring ---
    private List<String> ringTargets(Map<String, NodeEndpoint> members, String localNodeId) {
        List<String> sorted = new ArrayList<>(members.keySet());
        Collections.sort(sorted);
        if (sorted.size() <= 1) return Collections.emptyList();

        int myIndex = sorted.indexOf(localNodeId);
        if (myIndex < 0) return Collections.emptyList();

        int nextIndex = (myIndex + 1) % sorted.size();
        return List.of(sorted.get(nextIndex));
    }

    // --- STAR: non-center sends to center; center sends to all others ---
    private List<String> starTargets(
            Map<String, NodeEndpoint> members,
            String localNodeId,
            String starCenterId,
            boolean isOrigin
    ) {
        if (starCenterId == null || starCenterId.isBlank()) {
            return Collections.emptyList();
        }

        boolean isCenter = localNodeId.equals(starCenterId);
        if (isCenter) {
            List<String> targets = new ArrayList<>();
            for (String nodeId : members.keySet()) {
                if (!nodeId.equals(localNodeId)) {
                    targets.add(nodeId);
                }
            }
            return targets;
        } else {
            if (members.containsKey(starCenterId)) {
                return List.of(starCenterId);
            }
            return Collections.emptyList();
        }
    }
}
