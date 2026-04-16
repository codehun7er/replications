package com.codehun7er.benchmark;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.WriteQuorumMode;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

public class WorkloadGenerator {

    public BenchmarkResult runScenario(BenchmarkScenario benchmarkScenario, NodeEndpoint leaderEndpoint,
                                        List<NodeEndpoint> allNodeEndpoints) {
        return runScenario(benchmarkScenario, leaderEndpoint, allNodeEndpoints, null);
    }

    public BenchmarkResult runLeaderlessScenario(BenchmarkScenario benchmarkScenario,
                                                  List<NodeEndpoint> homeReplicaEndpoints,
                                                  List<NodeEndpoint> allNodeEndpoints) {
        if (homeReplicaEndpoints == null || homeReplicaEndpoints.isEmpty()) {
            throw new IllegalArgumentException("At least one home replica endpoint is required");
        }
        return runScenario(benchmarkScenario, homeReplicaEndpoints.get(0), allNodeEndpoints, homeReplicaEndpoints);
    }

    public BenchmarkResult runScenario(BenchmarkScenario benchmarkScenario, NodeEndpoint leaderEndpoint,
                                        List<NodeEndpoint> allNodeEndpoints, List<NodeEndpoint> leaderEndpoints) {
        if (leaderEndpoint == null && (leaderEndpoints == null || leaderEndpoints.isEmpty())) {
            throw new IllegalArgumentException("At least one leader endpoint is required");
        }

        if (allNodeEndpoints.isEmpty()) {
            throw new IllegalArgumentException("At least one node endpoint is required");
        }

        int keySpace = benchmarkScenario.keySpace();
        AtomicInteger operationCounter = new AtomicInteger();
        ExecutorService workerExecutorService = Executors.newFixedThreadPool(benchmarkScenario.threads());
        LatencyRecorder latencyRecorder = new LatencyRecorder();
        long benchmarkStartNanoseconds = System.nanoTime();

        for (int workerIndex = 0; workerIndex < benchmarkScenario.threads(); workerIndex++) {
            workerExecutorService.submit(() -> {
                TcpRequestClient tcpRequestClient = new TcpRequestClient(5000);

                while (true) {
                    int operationIndex = operationCounter.getAndIncrement();
                    if (operationIndex >= benchmarkScenario.totalOperations()) {
                        break;
                    }

                    boolean executePutOperation = ThreadLocalRandom.current().nextDouble() < benchmarkScenario.putRatio();
                    Envelope requestEnvelope = new Envelope();
                    requestEnvelope.setRequestId(UUID.randomUUID().toString());
                    requestEnvelope.setClientId("benchmark");

                    if (executePutOperation) {
                        requestEnvelope.setType(MessageType.CLIENT_PUT);
                        requestEnvelope.setKey("key-" + (operationIndex % keySpace));
                        requestEnvelope.setValue("value-" + operationIndex);
                    } else {
                        requestEnvelope.setType(MessageType.CLIENT_GET);
                        requestEnvelope.setKey("key-" + ThreadLocalRandom.current().nextInt(keySpace));
                    }

                    NodeEndpoint targetEndpoint;
                    if (executePutOperation) {
                        if (leaderEndpoints != null && !leaderEndpoints.isEmpty()) {
                            if (benchmarkScenario.clusterMode() == ClusterMode.LEADERLESS) {

                                targetEndpoint = leaderEndpoints.get(ThreadLocalRandom.current().nextInt(leaderEndpoints.size()));
                            } else {
                                int homeIndex = Math.abs(requestEnvelope.getKey().hashCode()) % leaderEndpoints.size();
                                targetEndpoint = leaderEndpoints.get(homeIndex);
                            }
                        } else {
                            targetEndpoint = leaderEndpoint;
                        }
                    } else {
                        if (benchmarkScenario.clusterMode() == ClusterMode.LEADERLESS && leaderEndpoints != null && !leaderEndpoints.isEmpty()) {

                            targetEndpoint = leaderEndpoints.get(ThreadLocalRandom.current().nextInt(leaderEndpoints.size()));
                        } else {
                            targetEndpoint = allNodeEndpoints.get(ThreadLocalRandom.current().nextInt(allNodeEndpoints.size()));
                        }
                    }

                    long requestStartNanoseconds = System.nanoTime();

                    try {
                        tcpRequestClient.sendRequest(targetEndpoint, requestEnvelope);
                    } catch (IOException ignoredException) {
                    }

                    long requestEndNanoseconds = System.nanoTime();
                    latencyRecorder.recordLatencyNanoseconds(requestEndNanoseconds - requestStartNanoseconds);
                }
            });
        }

        workerExecutorService.shutdown();
        try {
            if (!workerExecutorService.awaitTermination(10, TimeUnit.MINUTES)) {
                workerExecutorService.shutdownNow();
            }
        } catch (InterruptedException interruptedException) {
            workerExecutorService.shutdownNow();
            Thread.currentThread().interrupt();
        }

        long benchmarkEndNanoseconds = System.nanoTime();
        double benchmarkDurationSeconds = Math.max(0.001, (benchmarkEndNanoseconds - benchmarkStartNanoseconds) / 1_000_000_000.0);
        double throughputOperationsPerSecond = benchmarkScenario.totalOperations() / benchmarkDurationSeconds;

        long conflictCount = 0;
        long overwriteCount = 0;
        long staleReadCount = 0;
        long readRepairCount = 0;
        long hintsCreatedCount = 0;
        long hintsDeliveredCount = 0;
        long antiEntropyRunCount = 0;
        long antiEntropyRecoveredKeyCount = 0;

        if (benchmarkScenario.clusterMode() == ClusterMode.MULTI && leaderEndpoints != null) {
            for (NodeEndpoint ep : leaderEndpoints) {
                AggregatedMetrics aggregatedMetrics = fetchAggregatedMetrics(ep);
                conflictCount += aggregatedMetrics.conflictCount();
                overwriteCount += aggregatedMetrics.overwriteCount();
            }
        }
        if (benchmarkScenario.clusterMode() == ClusterMode.LEADERLESS) {

            for (NodeEndpoint nodeEndpoint : allNodeEndpoints) {
                AggregatedMetrics aggregatedMetrics = fetchAggregatedMetrics(nodeEndpoint);
                conflictCount += aggregatedMetrics.conflictCount();
                overwriteCount += aggregatedMetrics.overwriteCount();
                staleReadCount += aggregatedMetrics.staleReadCount();
                readRepairCount += aggregatedMetrics.readRepairCount();
                hintsCreatedCount += aggregatedMetrics.hintsCreatedCount();
                hintsDeliveredCount += aggregatedMetrics.hintsDeliveredCount();
                antiEntropyRunCount = Math.max(antiEntropyRunCount, aggregatedMetrics.antiEntropyRunCount());
                antiEntropyRecoveredKeyCount += aggregatedMetrics.antiEntropyRecoveredKeyCount();
            }
        }

        return new BenchmarkResult(
                benchmarkScenario.replicationMode(),
                benchmarkScenario.replicationFactor(),
                benchmarkScenario.semiSyncAcknowledgements(),
                benchmarkScenario.threads(),
                benchmarkScenario.putRatio(),
                benchmarkScenario.totalOperations(),
                throughputOperationsPerSecond,
                latencyRecorder.averageMilliseconds(),
                latencyRecorder.percentileMilliseconds(0.50),
                latencyRecorder.percentileMilliseconds(0.75),
                latencyRecorder.percentileMilliseconds(0.95),
                latencyRecorder.percentileMilliseconds(0.99),
                benchmarkScenario.clusterMode(),
                benchmarkScenario.topologyType(),
                benchmarkScenario.keySpace(),
                conflictCount,
                overwriteCount,
                benchmarkScenario.writeQuorum(),
                benchmarkScenario.readQuorum(),
                benchmarkScenario.writeQuorumMode(),
                benchmarkScenario.scenarioLabel(),
                staleReadCount,
                readRepairCount,
                hintsCreatedCount,
                hintsDeliveredCount,
                antiEntropyRunCount,
                antiEntropyRecoveredKeyCount,
                0
        );
    }

    private AggregatedMetrics fetchAggregatedMetrics(NodeEndpoint endpoint) {
        try {
            TcpRequestClient client = new TcpRequestClient(5000);
            Envelope request = new Envelope();
            request.setRequestId(UUID.randomUUID().toString());
            request.setClientId("benchmark");
            request.setType(MessageType.CLIENT_DUMP);
            Envelope response = client.sendRequest(endpoint, request);
            if (response != null && response.getStatus() == StatusCode.OK) {
                long conflicts = response.getConflictCount() != null ? response.getConflictCount() : 0;
                long overwrites = response.getOverwriteCount() != null ? response.getOverwriteCount() : 0;
                Map<String, Long> leaderlessMetrics = response.getMetrics();
                long staleReads = readMetric(leaderlessMetrics, "staleReads");
                long readRepairs = readMetric(leaderlessMetrics, "readRepairs");
                long hintsCreated = readMetric(leaderlessMetrics, "hintsCreated");
                long hintsDelivered = readMetric(leaderlessMetrics, "hintsDelivered");
                long antiEntropyRuns = readMetric(leaderlessMetrics, "antiEntropyRuns");
                long antiEntropyRecoveredKeys = readMetric(leaderlessMetrics, "antiEntropyRecoveredKeys");
                return new AggregatedMetrics(conflicts, overwrites, staleReads, readRepairs,
                        hintsCreated, hintsDelivered, antiEntropyRuns, antiEntropyRecoveredKeys);
            }
        } catch (IOException ignored) {
        }
        return new AggregatedMetrics(0, 0, 0, 0, 0, 0, 0, 0);
    }

    private long readMetric(Map<String, Long> metrics, String key) {
        if (metrics == null) {
            return 0;
        }
        Long value = metrics.get(key);
        return value == null ? 0 : value;
    }

    private record AggregatedMetrics(long conflictCount, long overwriteCount, long staleReadCount,
                                      long readRepairCount, long hintsCreatedCount, long hintsDeliveredCount,
                                      long antiEntropyRunCount, long antiEntropyRecoveredKeyCount) {
    }

}
