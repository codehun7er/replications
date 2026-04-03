package com.codehun7er.node.replication;

import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.node.state.NodeRuntimeState;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class TopologyRouter {
    private final NodeRuntimeState nodeRuntimeState;

    public TopologyRouter(NodeRuntimeState nodeRuntimeState) {
        this.nodeRuntimeState = nodeRuntimeState;
    }

    public List<String> getForwardingTargetNodeIds(String localNodeId, String senderNodeId, String originNodeId) {
        TopologyType topologyType = nodeRuntimeState.getTopologyType();
        return switch (topologyType) {
            case MESH -> computeMeshTargets(localNodeId, senderNodeId);
            case RING -> computeRingTargets(localNodeId);
            case STAR -> computeStarTargets(localNodeId, senderNodeId);
        };
    }

    private List<String> computeMeshTargets(String localNodeId, String senderNodeId) {
        List<String> targets = new ArrayList<>();
        List<String> allNodeIds = nodeRuntimeState.getSortedNodeIds();
        for (String nodeId : allNodeIds) {
            if (!nodeId.equals(localNodeId) && !nodeId.equals(senderNodeId)) {
                targets.add(nodeId);
            }
        }
        return targets;
    }

    private List<String> computeRingTargets(String localNodeId) {
        List<String> sortedNodeIds = nodeRuntimeState.getSortedNodeIds();
        if (sortedNodeIds.size() <= 1) {
            return Collections.emptyList();
        }

        int localIndex = sortedNodeIds.indexOf(localNodeId);
        if (localIndex < 0) {
            return Collections.emptyList();
        }

        int nextIndex = (localIndex + 1) % sortedNodeIds.size();
        return List.of(sortedNodeIds.get(nextIndex));
    }

    private List<String> computeStarTargets(String localNodeId, String senderNodeId) {
        String starCenterNodeId = nodeRuntimeState.getStarCenterNodeId();
        if (starCenterNodeId == null) {
            return Collections.emptyList();
        }

        if (localNodeId.equals(starCenterNodeId)) {
            List<String> targets = new ArrayList<>();
            List<String> allNodeIds = nodeRuntimeState.getSortedNodeIds();
            for (String nodeId : allNodeIds) {
                if (!nodeId.equals(localNodeId) && !nodeId.equals(senderNodeId)) {
                    targets.add(nodeId);
                }
            }
            return targets;
        }

        if (starCenterNodeId.equals(senderNodeId)) {
            return Collections.emptyList();
        }

        return List.of(starCenterNodeId);
    }
}
