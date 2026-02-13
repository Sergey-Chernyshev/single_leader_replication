package org.example.cluster;

import org.example.protocol.ClusterConfig;
import org.example.protocol.model.ProtocolMessages;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class ClusterState {
    private final ConcurrentMap<String, NodeEndpoint> members = new ConcurrentHashMap<String, NodeEndpoint>();
    private volatile String leaderNodeId;
    private volatile ClusterConfig clusterConfig = ClusterConfig.defaults();

    public void applyClusterUpdate(ProtocolMessages.ClusterUpdate clusterUpdate) {
        synchronized (this) {
            members.clear();
            members.putAll(clusterUpdate.members());
            leaderNodeId = clusterUpdate.leaderNodeId();
            clusterConfig = clusterUpdate.clusterConfig() == null
                    ? ClusterConfig.defaults()
                    : clusterUpdate.clusterConfig();
        }
    }

    public void addNode(NodeEndpoint endpoint) {
        members.put(endpoint.nodeId(), endpoint);
    }

    public void removeNode(String nodeId) {
        members.remove(nodeId);
    }

    public boolean hasNode(String nodeId) {
        return members.containsKey(nodeId);
    }

    public int size() {
        return members.size();
    }

    public Map<String, NodeEndpoint> getMembersSnapshot() {
        return Collections.unmodifiableMap(new HashMap<String, NodeEndpoint>(members));
    }

    public String getLeaderNodeId() {
        return leaderNodeId;
    }

    public void setLeaderNodeId(String leaderNodeId) {
        this.leaderNodeId = leaderNodeId;
    }

    public ClusterConfig getClusterConfig() {
        return clusterConfig;
    }

    public void setClusterConfig(ClusterConfig clusterConfig) {
        this.clusterConfig = clusterConfig;
    }
}
