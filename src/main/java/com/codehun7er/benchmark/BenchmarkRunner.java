package com.codehun7er.benchmark;

import com.codehun7er.cli.commands.ClusterBroadcastService;
import com.codehun7er.cli.state.ControllerClusterState;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.node.replication.ReplicationMode;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class BenchmarkRunner {
    private final ControllerClusterState controllerClusterState;
    private final ClusterBroadcastService clusterBroadcastService;
    private final WorkloadGenerator workloadGenerator;
    private final CsvResultWriter csvResultWriter;
    private final ChartGenerator chartGenerator;

    public BenchmarkRunner(ControllerClusterState controllerClusterState, ClusterBroadcastService clusterBroadcastService) {
        this.controllerClusterState = controllerClusterState;
        this.clusterBroadcastService = clusterBroadcastService;
        this.workloadGenerator = new WorkloadGenerator();
        this.csvResultWriter = new CsvResultWriter();
        this.chartGenerator = new ChartGenerator();
    }

    public List<BenchmarkResult> runMandatoryBenchmarks() throws IOException {
        int threads = 16;
        int totalOperations = 4000;
        List<BenchmarkScenario> benchmarkScenarios = new ArrayList<>();

        for (ReplicationMode mode : List.of(ReplicationMode.SYNC, ReplicationMode.ASYNC)) {
            for (int replicationFactor : List.of(1, 2, 3)) {
                for (double putRatio : List.of(0.8, 0.2)) {
                    benchmarkScenarios.add(new BenchmarkScenario(mode, replicationFactor, 1, threads, putRatio, totalOperations));
                }
            }
        }

        for (ReplicationMode mode : List.of(ReplicationMode.ASYNC, ReplicationMode.SEMI_SYNC, ReplicationMode.SYNC)) {
            for (double putRatio : List.of(0.8, 0.2)) {
                benchmarkScenarios.add(new BenchmarkScenario(mode, 3, 1, threads, putRatio, totalOperations));
            }
        }

        List<BenchmarkResult> benchmarkResults = new ArrayList<>();
        BenchmarkScenario warmupScenario = new BenchmarkScenario(ReplicationMode.ASYNC, 1, 1, threads, 0.8, 500);
        applyScenarioToClusterConfig(warmupScenario);
        Map<String, NodeEndpoint> nodesByIdForWarmup = controllerClusterState.getNodesByIdSnapshot();
        NodeEndpoint leaderEndpointForWarmup = controllerClusterState.getNodeEndpoint(controllerClusterState.getLeaderNodeId());
        workloadGenerator.runScenario(warmupScenario, leaderEndpointForWarmup, new ArrayList<>(nodesByIdForWarmup.values()));

        for (BenchmarkScenario benchmarkScenario : benchmarkScenarios) {
            applyScenarioToClusterConfig(benchmarkScenario);
            Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
            NodeEndpoint leaderEndpoint = controllerClusterState.getNodeEndpoint(controllerClusterState.getLeaderNodeId());
            benchmarkResults.add(workloadGenerator.runScenario(benchmarkScenario, leaderEndpoint, new ArrayList<>(nodesById.values())));
        }

        Path benchmarkDirectoryPath = Path.of("benchmarks");
        csvResultWriter.writeResults(benchmarkDirectoryPath.resolve("results.csv"), benchmarkResults);
        chartGenerator.generateCharts(benchmarkDirectoryPath, benchmarkResults);
        return benchmarkResults;
    }

    public List<BenchmarkResult> runMultiLeaderBenchmarks() throws IOException {
        int threads = 16;
        int totalOperations = 200000;
        List<BenchmarkResult> benchmarkResults = new ArrayList<>();

        // Part A: topology comparison (6 runs)
        for (TopologyType topology : List.of(TopologyType.MESH, TopologyType.RING, TopologyType.STAR)) {
            for (double putRatio : List.of(0.8, 0.2)) {
                BenchmarkScenario scenario = new BenchmarkScenario(
                        ReplicationMode.ASYNC, 1, 1, threads, putRatio, totalOperations,
                        ClusterMode.MULTI, topology, 10000);
                applyMultiLeaderScenario(scenario);
                benchmarkResults.add(runMultiLeaderScenario(scenario));
            }
        }

        // Part B: conflict intensity (2 runs)
        for (int keySpace : List.of(5, 10000)) {
            BenchmarkScenario scenario = new BenchmarkScenario(
                    ReplicationMode.ASYNC, 1, 1, 32, 1.0, totalOperations,
                    ClusterMode.MULTI, TopologyType.MESH, keySpace);
            applyMultiLeaderScenario(scenario);
            benchmarkResults.add(runMultiLeaderScenario(scenario));
        }

        // Part C: single vs multi comparison (4 runs)
        controllerClusterState.setClusterMode(ClusterMode.SINGLE);
        controllerClusterState.setReplicationMode(ReplicationMode.ASYNC);
        controllerClusterState.setReplicationFactor(1);
        controllerClusterState.setReplicationDelay(0, 0);
        clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        sleepQuietly(200);
        BenchmarkScenario singleAsync = new BenchmarkScenario(
                ReplicationMode.ASYNC, 1, 1, threads, 0.8, totalOperations,
                ClusterMode.SINGLE, null, 10000);
        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        NodeEndpoint leaderEndpoint = controllerClusterState.getNodeEndpoint(controllerClusterState.getLeaderNodeId());
        benchmarkResults.add(workloadGenerator.runScenario(singleAsync, leaderEndpoint, new ArrayList<>(nodesById.values())));

        controllerClusterState.setReplicationMode(ReplicationMode.SYNC);
        controllerClusterState.setReplicationFactor(3);
        clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        sleepQuietly(200);
        BenchmarkScenario singleSync = new BenchmarkScenario(
                ReplicationMode.SYNC, 3, 1, threads, 0.8, totalOperations,
                ClusterMode.SINGLE, null, 10000);
        benchmarkResults.add(workloadGenerator.runScenario(singleSync, leaderEndpoint, new ArrayList<>(nodesById.values())));

        for (TopologyType topology : List.of(TopologyType.MESH, TopologyType.STAR)) {
            BenchmarkScenario scenario = new BenchmarkScenario(
                    ReplicationMode.ASYNC, 1, 1, threads, 0.8, totalOperations,
                    ClusterMode.MULTI, topology, 10000);
            applyMultiLeaderScenario(scenario);
            benchmarkResults.add(runMultiLeaderScenario(scenario));
        }

        Path benchmarkDirectoryPath = Path.of("benchmarks");
        csvResultWriter.writeResults(benchmarkDirectoryPath.resolve("multi_leader_results.csv"), benchmarkResults);
        chartGenerator.generateMultiLeaderCharts(benchmarkDirectoryPath, benchmarkResults);
        return benchmarkResults;
    }

    private BenchmarkResult runMultiLeaderScenario(BenchmarkScenario scenario) {
        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        Set<String> leaderIds = controllerClusterState.getLeaderNodeIds();
        List<NodeEndpoint> leaderEndpoints = new ArrayList<>();
        for (String leaderId : leaderIds) {
            NodeEndpoint ep = nodesById.get(leaderId);
            if (ep != null) {
                leaderEndpoints.add(ep);
            }
        }
        return workloadGenerator.runScenario(scenario, leaderEndpoints.isEmpty() ? null : leaderEndpoints.get(0),
                new ArrayList<>(nodesById.values()), leaderEndpoints);
    }

    private void applyMultiLeaderScenario(BenchmarkScenario scenario) {
        controllerClusterState.setClusterMode(ClusterMode.MULTI);
        controllerClusterState.setTopologyType(scenario.topologyType());
        if (scenario.topologyType() == TopologyType.STAR) {
            Set<String> leaderIds = controllerClusterState.getLeaderNodeIds();
            if (!leaderIds.isEmpty()) {
                controllerClusterState.setStarCenterNodeId(leaderIds.iterator().next());
            }
        }
        controllerClusterState.setReplicationDelay(0, 0);
        clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        sleepQuietly(200);
    }

    private void applyScenarioToClusterConfig(BenchmarkScenario benchmarkScenario) {
        controllerClusterState.setClusterMode(ClusterMode.SINGLE);
        controllerClusterState.setReplicationMode(benchmarkScenario.replicationMode());
        controllerClusterState.setReplicationFactor(benchmarkScenario.replicationFactor());
        if (benchmarkScenario.replicationMode() == ReplicationMode.SEMI_SYNC) {
            controllerClusterState.setSemiSyncAcknowledgements(benchmarkScenario.semiSyncAcknowledgements());
        }

        controllerClusterState.setReplicationDelay(0, 0);
        clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        sleepQuietly(100);
    }

    private void sleepQuietly(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
        }
    }
}
