package com.codehun7er.benchmark;

import com.codehun7er.cli.commands.ClusterBroadcastService;
import com.codehun7er.cli.state.ControllerClusterState;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.node.NodeApplication;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;

public final class LeaderlessBenchmarkDriver {
    public static void main(String[] args) throws IOException {
        List<String> homeReplicaNodeIds = List.of("h1", "h2", "h3", "h4", "h5");
        List<String> spareNodeIds = List.of("s1", "s2");

        List<NodeApplication> startedNodeApplications = new ArrayList<>();
        ControllerClusterState controllerClusterState = new ControllerClusterState();
        try {
            for (String homeReplicaNodeId : homeReplicaNodeIds) {
                int freePort = nextFreePort();
                NodeApplication nodeApplication = new NodeApplication(homeReplicaNodeId, "127.0.0.1", freePort);
                nodeApplication.start();
                startedNodeApplications.add(nodeApplication);
                controllerClusterState.addNode(homeReplicaNodeId, "127.0.0.1", freePort);
            }

            for (String spareNodeId : spareNodeIds) {
                int freePort = nextFreePort();
                NodeApplication nodeApplication = new NodeApplication(spareNodeId, "127.0.0.1", freePort);
                nodeApplication.start();
                startedNodeApplications.add(nodeApplication);
                controllerClusterState.addNode(spareNodeId, "127.0.0.1", freePort);
            }

            controllerClusterState.setHomeReplicas(homeReplicaNodeIds);
            controllerClusterState.setSpareNodes(spareNodeIds);
            controllerClusterState.setWriteQuorumMode(WriteQuorumMode.STRICT);
            controllerClusterState.setClusterMode(ClusterMode.LEADERLESS);
            controllerClusterState.setQuorum(3, 3);
            controllerClusterState.setReplicationDelay(0, 0);

            ClusterBroadcastService clusterBroadcastService = new ClusterBroadcastService();
            clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);

            BenchmarkRunner benchmarkRunner = new BenchmarkRunner(controllerClusterState, clusterBroadcastService);
            List<BenchmarkResult> benchmarkResults = benchmarkRunner.runLeaderlessBenchmarks();
            System.out.println("Leaderless benchmark completed. Scenarios=" + benchmarkResults.size()
                    + " results=benchmarks/leaderless_results.csv");
        } finally {
            for (NodeApplication startedNodeApplication : startedNodeApplications) {
                startedNodeApplication.stop();
            }
        }
    }

    private static int nextFreePort() throws IOException {
        try (ServerSocket serverSocket = new ServerSocket(0)) {
            return serverSocket.getLocalPort();
        }
    }

    private LeaderlessBenchmarkDriver() {
    }
}
