package com.codehun7er.benchmark;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;

import java.io.IOException;
import java.util.List;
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
                            int homeIndex = Math.abs(requestEnvelope.getKey().hashCode()) % leaderEndpoints.size();
                            targetEndpoint = leaderEndpoints.get(homeIndex);
                        } else {
                            targetEndpoint = leaderEndpoint;
                        }
                    } else {
                        targetEndpoint = allNodeEndpoints.get(ThreadLocalRandom.current().nextInt(allNodeEndpoints.size()));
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
        if (benchmarkScenario.clusterMode() == ClusterMode.MULTI && leaderEndpoints != null) {
            for (NodeEndpoint ep : leaderEndpoints) {
                long[] metrics = fetchMetrics(ep);
                conflictCount += metrics[0];
                overwriteCount += metrics[1];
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
                overwriteCount
        );
    }

    private long[] fetchMetrics(NodeEndpoint endpoint) {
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
                return new long[]{conflicts, overwrites};
            }
        } catch (IOException ignored) {
        }
        return new long[]{0, 0};
    }
}
