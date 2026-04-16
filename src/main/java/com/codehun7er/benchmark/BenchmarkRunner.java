package com.codehun7er.benchmark;

import com.codehun7er.cli.commands.ClusterBroadcastService;
import com.codehun7er.cli.state.ControllerClusterState;
import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.node.replication.ReplicationMode;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class BenchmarkRunner {
    private final ControllerClusterState controllerClusterState;
    private final ClusterBroadcastService clusterBroadcastService;
    private final WorkloadGenerator workloadGenerator;
    private final CsvResultWriter csvResultWriter;
    private final ChartGenerator chartGenerator;

    private final TcpRequestClient tcpRequestClient = new TcpRequestClient(10000);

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

        for (TopologyType topology : List.of(TopologyType.MESH, TopologyType.RING, TopologyType.STAR)) {
            for (double putRatio : List.of(0.8, 0.2)) {
                BenchmarkScenario scenario = new BenchmarkScenario(
                        ReplicationMode.ASYNC, 1, 1, threads, putRatio, totalOperations,
                        ClusterMode.MULTI, topology, 10000);
                applyMultiLeaderScenario(scenario);
                benchmarkResults.add(runMultiLeaderScenario(scenario));
            }
        }

        for (int keySpace : List.of(5, 10000)) {
            BenchmarkScenario scenario = new BenchmarkScenario(
                    ReplicationMode.ASYNC, 1, 1, 32, 1.0, totalOperations,
                    ClusterMode.MULTI, TopologyType.MESH, keySpace);
            applyMultiLeaderScenario(scenario);
            benchmarkResults.add(runMultiLeaderScenario(scenario));
        }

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

    public List<BenchmarkResult> runLeaderlessBenchmarks() throws IOException {
        int threads = Integer.getInteger("benchmark.threads", 16);

        int totalOperationsPerRun = Integer.getInteger("benchmark.totalOps", 200_000);
        int keySpace = Integer.getInteger("benchmark.keySpace", 10_000);
        List<BenchmarkResult> benchmarkResults = new ArrayList<>();

        List<String> homeReplicaNodeIds = controllerClusterState.getHomeReplicaNodeIds();
        List<String> spareNodeIds = controllerClusterState.getSpareNodeIds();
        if (homeReplicaNodeIds.size() != 5 || spareNodeIds.size() != 2) {
            throw new IllegalStateException("Leaderless benchmarks require exactly 5 home replicas and 2 spare nodes to be configured first");
        }

        List<NodeEndpoint> originalHomeReplicaEndpoints = new ArrayList<>();
        for (String homeReplicaNodeId : homeReplicaNodeIds) {
            originalHomeReplicaEndpoints.add(controllerClusterState.getNodeEndpoint(homeReplicaNodeId));
        }

        int[][] quorumPairs = {{3, 3}, {4, 2}, {5, 1}};
        double[] putRatios = {0.8, 0.2};
        for (int[] quorumPair : quorumPairs) {
            for (double putRatio : putRatios) {
                String scenarioLabel = String.format("partA-strict-W%d-R%d-put%.1f", quorumPair[0], quorumPair[1], putRatio);
                BenchmarkScenario benchmarkScenario = buildLeaderlessScenario(
                        threads, putRatio, totalOperationsPerRun, keySpace,
                        quorumPair[0], quorumPair[1], WriteQuorumMode.STRICT, scenarioLabel);
                applyLeaderlessClusterConfig(benchmarkScenario, homeReplicaNodeIds);
                resetNodeMetrics(homeReplicaNodeIds);
                benchmarkResults.add(runLeaderlessScenario(benchmarkScenario, homeReplicaNodeIds));
            }
        }

        String downedHomeNodeId = homeReplicaNodeIds.get(homeReplicaNodeIds.size() - 1);
        NodeEndpoint originalDownedEndpoint = controllerClusterState.getNodeEndpoint(downedHomeNodeId);
        try {

            controllerClusterState.overrideNodeEndpoint(downedHomeNodeId, "127.0.0.1", 1);

            for (WriteQuorumMode writeQuorumMode : List.of(WriteQuorumMode.STRICT, WriteQuorumMode.SLOPPY)) {
                String scenarioLabel = String.format("partB-%s-W3-R3-put0.8-oneHomeDown", writeQuorumMode.name().toLowerCase());
                BenchmarkScenario benchmarkScenario = buildLeaderlessScenario(
                        threads, 0.8, totalOperationsPerRun, keySpace,
                        3, 3, writeQuorumMode, scenarioLabel);
                applyLeaderlessClusterConfig(benchmarkScenario, homeReplicaNodeIds);
                resetNodeMetrics(homeReplicaNodeIds);
                benchmarkResults.add(runLeaderlessScenario(benchmarkScenario, homeReplicaNodeIds));
            }
        } finally {

            controllerClusterState.overrideNodeEndpoint(
                    downedHomeNodeId, originalDownedEndpoint.getHost(), originalDownedEndpoint.getPort());
            BenchmarkScenario restoreScenario = buildLeaderlessScenario(threads, 0.8, 1, keySpace, 3, 3, WriteQuorumMode.STRICT, "partB-restore");
            applyLeaderlessClusterConfig(restoreScenario, homeReplicaNodeIds);
        }

        BenchmarkResult recoveryResult = runLeaderlessRecoveryBenchmark(homeReplicaNodeIds, keySpace, threads);
        benchmarkResults.add(recoveryResult);

        Path benchmarkDirectoryPath = Path.of("benchmarks");
        csvResultWriter.writeResults(benchmarkDirectoryPath.resolve("leaderless_results.csv"), benchmarkResults);
        chartGenerator.generateLeaderlessCharts(benchmarkDirectoryPath, benchmarkResults);
        return benchmarkResults;
    }

    private BenchmarkResult runLeaderlessScenario(BenchmarkScenario benchmarkScenario, List<String> homeReplicaNodeIds) {
        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        List<NodeEndpoint> homeReplicaEndpoints = new ArrayList<>();
        for (String homeReplicaNodeId : homeReplicaNodeIds) {
            NodeEndpoint nodeEndpoint = nodesById.get(homeReplicaNodeId);
            if (nodeEndpoint != null) {
                homeReplicaEndpoints.add(nodeEndpoint);
            }
        }
        return workloadGenerator.runLeaderlessScenario(benchmarkScenario, homeReplicaEndpoints, new ArrayList<>(nodesById.values()));
    }

    private BenchmarkScenario buildLeaderlessScenario(int threads, double putRatio, int totalOperations, int keySpace,
                                                        int writeQuorum, int readQuorum, WriteQuorumMode writeQuorumMode,
                                                        String scenarioLabel) {
        return new BenchmarkScenario(
                ReplicationMode.ASYNC, 1, 1,
                threads, putRatio, totalOperations,
                ClusterMode.LEADERLESS, null, keySpace,
                writeQuorum, readQuorum, writeQuorumMode, scenarioLabel);
    }

    private void applyLeaderlessClusterConfig(BenchmarkScenario benchmarkScenario, List<String> homeReplicaNodeIds) {
        controllerClusterState.setClusterMode(ClusterMode.LEADERLESS);
        controllerClusterState.setHomeReplicas(homeReplicaNodeIds);
        controllerClusterState.setWriteQuorumMode(benchmarkScenario.writeQuorumMode());
        controllerClusterState.setQuorum(benchmarkScenario.writeQuorum(), benchmarkScenario.readQuorum());
        controllerClusterState.setReplicationDelay(0, 0);
        clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        sleepQuietly(200);
    }

    private void resetNodeMetrics(List<String> homeReplicaNodeIds) {
        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        for (NodeEndpoint nodeEndpoint : nodesById.values()) {
            sendClientControlRequest(nodeEndpoint, MessageType.CLIENT_RESET_METRICS);
        }
    }

    private BenchmarkResult runLeaderlessRecoveryBenchmark(List<String> homeReplicaNodeIds, int keySpace, int threads) throws IOException {

        BenchmarkScenario seedScenario = buildLeaderlessScenario(
                threads, 1.0, keySpace, keySpace, 3, 3, WriteQuorumMode.STRICT, "partC-seed");
        applyLeaderlessClusterConfig(seedScenario, homeReplicaNodeIds);
        runLeaderlessScenario(seedScenario, homeReplicaNodeIds);
        sleepQuietly(200);

        String targetHomeNodeId = homeReplicaNodeIds.get(2);
        NodeEndpoint targetHomeEndpoint = controllerClusterState.getNodeEndpoint(targetHomeNodeId);
        sendClientControlRequest(targetHomeEndpoint, MessageType.CLIENT_WIPE_DATA);

        NodeEndpoint coordinatorEndpoint = controllerClusterState.getNodeEndpoint(homeReplicaNodeIds.get(0));
        long recoveryStartNanoseconds = System.nanoTime();
        Envelope antiEntropyResponse = sendClientControlRequest(coordinatorEndpoint, MessageType.CLIENT_RUN_ANTI_ENTROPY);
        long recoveryEndNanoseconds = System.nanoTime();
        long recoveryTimeMilliseconds = (recoveryEndNanoseconds - recoveryStartNanoseconds) / 1_000_000L;

        long recoveredKeyCount = 0;
        if (antiEntropyResponse != null && antiEntropyResponse.getAntiEntropyRecoveredKeys() != null) {
            recoveredKeyCount = antiEntropyResponse.getAntiEntropyRecoveredKeys();
        }

        return new BenchmarkResult(
                ReplicationMode.ASYNC, 1, 1,
                threads, 0.0, 0,
                0, 0, 0, 0, 0, 0,
                ClusterMode.LEADERLESS, null, keySpace, 0, 0,
                3, 3, WriteQuorumMode.STRICT, "partC-recovery",
                0, 0, 0, 0, 1, recoveredKeyCount, recoveryTimeMilliseconds);
    }

    private Envelope sendClientControlRequest(NodeEndpoint targetEndpoint, MessageType messageType) {
        try {
            Envelope envelope = new Envelope();
            envelope.setRequestId(UUID.randomUUID().toString());
            envelope.setClientId("benchmark");
            envelope.setType(messageType);
            Envelope response = tcpRequestClient.sendRequest(targetEndpoint, envelope);
            if (response != null && response.getStatus() != StatusCode.OK) {
                return null;
            }
            return response;
        } catch (IOException ignored) {
            return null;
        }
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
