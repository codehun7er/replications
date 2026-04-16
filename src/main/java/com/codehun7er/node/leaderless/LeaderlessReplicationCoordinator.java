package com.codehun7er.node.leaderless;

import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.node.clock.LamportClock;
import com.codehun7er.node.leaderless.hint.HintStore;
import com.codehun7er.node.replication.ReplicationCoordinator;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.SeenOperationRegistry;
import com.codehun7er.node.storage.VersionedKeyValueStore;
import com.codehun7er.node.storage.VersionedValue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class LeaderlessReplicationCoordinator implements ReplicationCoordinator {
    private final NodeRuntimeState nodeRuntimeState;
    private final VersionedKeyValueStore versionedKeyValueStore;
    private final LamportClock lamportClock;
    private final SeenOperationRegistry seenOperationRegistry;
    private final HintStore hintStore;
    private final TcpRequestClient tcpRequestClient;
    private final ExecutorService quorumExecutorService;
    private final ReadRepairService readRepairService;
    private final SloppyHintDispatcher sloppyHintDispatcher;

    public LeaderlessReplicationCoordinator(NodeRuntimeState nodeRuntimeState,
                                             VersionedKeyValueStore versionedKeyValueStore,
                                             LamportClock lamportClock,
                                             SeenOperationRegistry seenOperationRegistry,
                                             HintStore hintStore) {
        this.nodeRuntimeState = nodeRuntimeState;
        this.versionedKeyValueStore = versionedKeyValueStore;
        this.lamportClock = lamportClock;
        this.seenOperationRegistry = seenOperationRegistry;
        this.hintStore = hintStore;
        this.tcpRequestClient = new TcpRequestClient(2000);
        this.quorumExecutorService = Executors.newCachedThreadPool();
        this.readRepairService = new ReadRepairService(nodeRuntimeState, versionedKeyValueStore, tcpRequestClient);
        this.sloppyHintDispatcher = new SloppyHintDispatcher(nodeRuntimeState, tcpRequestClient);
    }

    @Override
    public Envelope handleClientPut(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank() || requestEnvelope.getKey().contains(" ")) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "Key must be non-empty and must not contain spaces");
        }

        LeaderlessConfig leaderlessConfig = nodeRuntimeState.getLeaderlessConfigSnapshot();
        try {
            leaderlessConfig.validateForLeaderlessMode();
        } catch (IllegalArgumentException invalidConfigException) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.INVALID_CONFIG, invalidConfigException.getMessage());
        }

        String localNodeId = nodeRuntimeState.getLocalNodeId();
        long lamport = lamportClock.tick();
        String value = requestEnvelope.getValue() == null ? "" : requestEnvelope.getValue();
        String operationId = UUID.randomUUID().toString();
        VersionedValue versionedValue = new VersionedValue(value, lamport, localNodeId, operationId);

        Envelope replicationEnvelope = buildReplicationWriteEnvelope(operationId, localNodeId,
                requestEnvelope.getKey(), value, versionedValue);

        List<String> homeReplicaNodeIds = leaderlessConfig.getHomeReplicaNodeIds();
        int requiredAcknowledgements = leaderlessConfig.getWriteQuorum();
        int timeoutMilliseconds = nodeRuntimeState.getReplicationConfigSnapshot().getHotPathTimeoutMilliseconds();

        Map<String, Future<Boolean>> homeReplicaFutures = new LinkedHashMap<>();
        for (String homeReplicaNodeId : homeReplicaNodeIds) {
            if (homeReplicaNodeId.equals(localNodeId)) {
                homeReplicaFutures.put(homeReplicaNodeId, quorumExecutorService.submit(() -> {
                    applyReplicationWriteLocally(operationId, requestEnvelope.getKey(), versionedValue);
                    return Boolean.TRUE;
                }));
                continue;
            }
            homeReplicaFutures.put(homeReplicaNodeId,
                    quorumExecutorService.submit(() -> sendReplicationWrite(replicationEnvelope, homeReplicaNodeId)));
        }

        WriteQuorumOutcome writeQuorumOutcome = collectHomeReplicaOutcomes(homeReplicaFutures, timeoutMilliseconds);
        int acknowledgedHomeReplicaCount = writeQuorumOutcome.acknowledgedHomeNodeIds().size();

        if (acknowledgedHomeReplicaCount >= requiredAcknowledgements) {
            return Envelope.okResponse(requestEnvelope.getRequestId());
        }

        if (leaderlessConfig.getWriteQuorumMode() == WriteQuorumMode.SLOPPY) {
            int additionalAcksNeeded = requiredAcknowledgements - acknowledgedHomeReplicaCount;
            int spareAcknowledgements = sloppyHintDispatcher.storeHintsOnSpareNodes(
                    writeQuorumOutcome.unreachableHomeNodeIds(),
                    leaderlessConfig.getSpareNodeIds(),
                    operationId,
                    requestEnvelope.getKey(),
                    versionedValue,
                    additionalAcksNeeded);
            if (acknowledgedHomeReplicaCount + spareAcknowledgements >= requiredAcknowledgements) {
                return Envelope.okResponse(requestEnvelope.getRequestId());
            }
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.NOT_ENOUGH_REPLICAS,
                    "Sloppy quorum reached only " + (acknowledgedHomeReplicaCount + spareAcknowledgements)
                            + " of " + requiredAcknowledgements + " required acks");
        }
        return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.NOT_ENOUGH_REPLICAS,
                "Strict quorum reached only " + acknowledgedHomeReplicaCount + " of " + requiredAcknowledgements + " required acks");
    }

    @Override
    public Envelope handleClientGet(Envelope requestEnvelope) {
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "GET requires non-empty key");
        }

        LeaderlessConfig leaderlessConfig = nodeRuntimeState.getLeaderlessConfigSnapshot();
        try {
            leaderlessConfig.validateForLeaderlessMode();
        } catch (IllegalArgumentException invalidConfigException) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.INVALID_CONFIG, invalidConfigException.getMessage());
        }

        String localNodeId = nodeRuntimeState.getLocalNodeId();
        List<String> homeReplicaNodeIds = leaderlessConfig.getHomeReplicaNodeIds();

        List<Future<ReadResponse>> readFutures = new ArrayList<>();
        for (String homeReplicaNodeId : homeReplicaNodeIds) {
            if (homeReplicaNodeId.equals(localNodeId)) {
                VersionedValue localVersionedValue = versionedKeyValueStore.get(requestEnvelope.getKey());
                readFutures.add(CompletableFuture.completedFuture(new ReadResponse(localNodeId, localVersionedValue, true)));
                continue;
            }
            readFutures.add(quorumExecutorService.submit(() -> fetchReadFromHomeReplica(requestEnvelope.getKey(), homeReplicaNodeId)));
        }

        int requiredReadAcknowledgements = leaderlessConfig.getReadQuorum();
        int timeoutMilliseconds = nodeRuntimeState.getReplicationConfigSnapshot().getHotPathTimeoutMilliseconds();
        List<ReadResponse> collectedResponses = awaitReadQuorum(readFutures, requiredReadAcknowledgements, timeoutMilliseconds);

        if (collectedResponses.size() < requiredReadAcknowledgements) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.NOT_ENOUGH_REPLICAS,
                    "Read quorum reached only " + collectedResponses.size() + " of " + requiredReadAcknowledgements + " required responses");
        }

        VersionedValue winningVersionedValue = pickWinningVersion(collectedResponses);
        scheduleAsyncReadRepair(requestEnvelope.getKey(), winningVersionedValue, collectedResponses);

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setKey(requestEnvelope.getKey());
        if (winningVersionedValue != null) {
            responseEnvelope.setValue(winningVersionedValue.value());
            responseEnvelope.setVersion(new VersionInfo(winningVersionedValue.lamport(), winningVersionedValue.nodeId()));
        }
        return responseEnvelope;
    }

    @Override
    public Envelope handleClientDump(Envelope requestEnvelope) {
        Map<String, VersionedValue> snapshot = versionedKeyValueStore.snapshot();
        Map<String, String> dumpData = new LinkedHashMap<>();
        Map<String, VersionInfo> dumpVersions = new LinkedHashMap<>();
        for (Map.Entry<String, VersionedValue> entry : snapshot.entrySet()) {
            dumpData.put(entry.getKey(), entry.getValue().value());
            dumpVersions.put(entry.getKey(), new VersionInfo(entry.getValue().lamport(), entry.getValue().nodeId()));
        }
        Envelope responseEnvelope = Envelope.dumpResponse(requestEnvelope.getRequestId(), dumpData);
        responseEnvelope.setDumpVersions(dumpVersions);
        responseEnvelope.setConflictCount(versionedKeyValueStore.getConflictCount());
        responseEnvelope.setOverwriteCount(versionedKeyValueStore.getOverwriteCount());

        Map<String, Long> leaderlessMetrics = new LinkedHashMap<>();
        leaderlessMetrics.put("staleReads", nodeRuntimeState.getStaleReadCount());
        leaderlessMetrics.put("readRepairs", nodeRuntimeState.getReadRepairCount());
        leaderlessMetrics.put("hintsCreated", nodeRuntimeState.getHintsCreatedCount());
        leaderlessMetrics.put("hintsDelivered", nodeRuntimeState.getHintsDeliveredCount());
        leaderlessMetrics.put("antiEntropyRuns", nodeRuntimeState.getAntiEntropyRunCount());
        leaderlessMetrics.put("antiEntropyRecoveredKeys", nodeRuntimeState.getAntiEntropyRecoveredKeyCount());
        responseEnvelope.setMetrics(leaderlessMetrics);
        return responseEnvelope;
    }

    @Override
    public Envelope handleReplicationPut(Envelope requestEnvelope) {
        return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST,
                "Legacy REPL_PUT is not accepted in leaderless mode");
    }

    public Envelope handleReplicationWrite(Envelope requestEnvelope) {
        if (requestEnvelope.getOperationId() == null || requestEnvelope.getOperationId().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "REPL_WRITE requires operationId");
        }
        if (requestEnvelope.getKey() == null || requestEnvelope.getKey().isBlank()) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "REPL_WRITE requires key");
        }
        VersionInfo versionInfo = requestEnvelope.getVersion();
        if (versionInfo == null || versionInfo.getNodeId() == null) {
            return Envelope.errorResponse(requestEnvelope.getRequestId(), ErrorCode.BAD_REQUEST, "REPL_WRITE requires version");
        }

        lamportClock.merge(versionInfo.getLamport());
        VersionedValue incomingValue = new VersionedValue(
                requestEnvelope.getValue() == null ? "" : requestEnvelope.getValue(),
                versionInfo.getLamport(),
                versionInfo.getNodeId(),
                requestEnvelope.getOperationId());
        versionedKeyValueStore.putIfWins(requestEnvelope.getKey(), incomingValue);
        seenOperationRegistry.registerIfAbsent(requestEnvelope.getOperationId());

        Envelope responseEnvelope = Envelope.okResponse(requestEnvelope.getRequestId());
        responseEnvelope.setType(MessageType.REPL_WRITE_ACK);
        responseEnvelope.setOperationId(requestEnvelope.getOperationId());
        responseEnvelope.setSourceNodeId(nodeRuntimeState.getLocalNodeId());
        return responseEnvelope;
    }

    public HintStore getHintStore() {
        return hintStore;
    }

    private WriteQuorumOutcome collectHomeReplicaOutcomes(Map<String, Future<Boolean>> homeReplicaFutures, int timeoutMilliseconds) {
        long deadlineNanoseconds = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(1, timeoutMilliseconds));
        List<String> acknowledgedHomeNodeIds = new ArrayList<>();
        List<String> unreachableHomeNodeIds = new ArrayList<>();
        for (Map.Entry<String, Future<Boolean>> entry : homeReplicaFutures.entrySet()) {
            long remainingNanoseconds = deadlineNanoseconds - System.nanoTime();
            if (remainingNanoseconds <= 0) {
                unreachableHomeNodeIds.add(entry.getKey());
                entry.getValue().cancel(true);
                continue;
            }
            try {
                Boolean acknowledged = entry.getValue().get(remainingNanoseconds, TimeUnit.NANOSECONDS);
                if (Boolean.TRUE.equals(acknowledged)) {
                    acknowledgedHomeNodeIds.add(entry.getKey());
                } else {
                    unreachableHomeNodeIds.add(entry.getKey());
                }
            } catch (TimeoutException timeoutException) {
                unreachableHomeNodeIds.add(entry.getKey());
                entry.getValue().cancel(true);
            } catch (Exception ignored) {
                unreachableHomeNodeIds.add(entry.getKey());
            }
        }
        return new WriteQuorumOutcome(acknowledgedHomeNodeIds, unreachableHomeNodeIds);
    }

    private ReadResponse fetchReadFromHomeReplica(String key, String homeReplicaNodeId) {
        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(homeReplicaNodeId);
        if (targetEndpoint == null) {
            return new ReadResponse(homeReplicaNodeId, null, false);
        }
        Envelope readQueryEnvelope = new Envelope();
        readQueryEnvelope.setType(MessageType.READ_QUERY);
        readQueryEnvelope.setRequestId(UUID.randomUUID().toString());
        readQueryEnvelope.setClientId(nodeRuntimeState.getLocalNodeId());
        readQueryEnvelope.setKey(key);
        try {
            Envelope readResponse = tcpRequestClient.sendRequest(targetEndpoint, readQueryEnvelope);
            if (readResponse == null || readResponse.getStatus() != StatusCode.OK) {
                return new ReadResponse(homeReplicaNodeId, null, false);
            }
            VersionInfo versionInfo = readResponse.getVersion();
            if (versionInfo == null || readResponse.getValue() == null) {
                return new ReadResponse(homeReplicaNodeId, null, true);
            }
            String payloadOperationId = readResponse.getOperationId() == null ? "" : readResponse.getOperationId();
            return new ReadResponse(homeReplicaNodeId,
                    new VersionedValue(readResponse.getValue(), versionInfo.getLamport(), versionInfo.getNodeId(), payloadOperationId),
                    true);
        } catch (IOException ignored) {
            return new ReadResponse(homeReplicaNodeId, null, false);
        }
    }

    private List<ReadResponse> awaitReadQuorum(List<Future<ReadResponse>> futures, int requiredAcknowledgements, int timeoutMilliseconds) {
        long deadlineNanoseconds = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(1, timeoutMilliseconds));
        List<ReadResponse> collectedResponses = new ArrayList<>();
        for (Future<ReadResponse> future : futures) {
            long remainingNanoseconds = deadlineNanoseconds - System.nanoTime();
            if (remainingNanoseconds <= 0) {
                break;
            }
            try {
                ReadResponse readResponse = future.get(remainingNanoseconds, TimeUnit.NANOSECONDS);
                if (readResponse != null && readResponse.reachable()) {
                    collectedResponses.add(readResponse);
                    if (collectedResponses.size() >= requiredAcknowledgements) {
                        return collectedResponses;
                    }
                }
            } catch (TimeoutException timeoutException) {
                break;
            } catch (Exception ignored) {
            }
        }
        return collectedResponses;
    }

    private VersionedValue pickWinningVersion(List<ReadResponse> collectedResponses) {
        VersionedValue winningVersionedValue = null;
        for (ReadResponse readResponse : collectedResponses) {
            if (readResponse.versionedValue() == null) {
                continue;
            }
            if (winningVersionedValue == null || readResponse.versionedValue().winsOver(winningVersionedValue)) {
                winningVersionedValue = readResponse.versionedValue();
            }
        }
        return winningVersionedValue;
    }

    private void scheduleAsyncReadRepair(String key, VersionedValue winningVersionedValue, List<ReadResponse> collectedResponses) {
        if (winningVersionedValue == null) {
            return;
        }
        List<String> staleHomeReplicaNodeIds = new ArrayList<>();
        for (ReadResponse readResponse : collectedResponses) {
            VersionedValue replicaVersionedValue = readResponse.versionedValue();
            if (replicaVersionedValue == null || winningVersionedValue.winsOver(replicaVersionedValue)) {
                staleHomeReplicaNodeIds.add(readResponse.nodeId());
            }
        }
        readRepairService.scheduleRepair(key, winningVersionedValue, staleHomeReplicaNodeIds);
    }

    private void applyReplicationWriteLocally(String operationId, String key, VersionedValue versionedValue) {
        versionedKeyValueStore.putIfWins(key, versionedValue);
        seenOperationRegistry.registerIfAbsent(operationId);
    }

    private Envelope buildReplicationWriteEnvelope(String operationId, String coordinatorNodeId,
                                                    String key, String value, VersionedValue versionedValue) {
        Envelope envelope = new Envelope();
        envelope.setType(MessageType.REPL_WRITE);
        envelope.setOperationId(operationId);
        envelope.setOriginNodeId(coordinatorNodeId);
        envelope.setSourceNodeId(coordinatorNodeId);
        envelope.setKey(key);
        envelope.setValue(value);
        envelope.setVersion(new VersionInfo(versionedValue.lamport(), versionedValue.nodeId()));
        envelope.setRequestId(UUID.randomUUID().toString());
        envelope.setClientId(coordinatorNodeId);
        return envelope;
    }

    private boolean sendReplicationWrite(Envelope replicationEnvelope, String targetNodeId) {
        NodeEndpoint targetEndpoint = nodeRuntimeState.getNodeEndpoint(targetNodeId);
        if (targetEndpoint == null) {
            return false;
        }
        try {
            Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, replicationEnvelope);
            return responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK;
        } catch (IOException ignored) {
            return false;
        }
    }

    @Override
    public void shutdown() {
        quorumExecutorService.shutdownNow();
        readRepairService.shutdown();
    }

    private record WriteQuorumOutcome(List<String> acknowledgedHomeNodeIds, List<String> unreachableHomeNodeIds) {
    }

    private record ReadResponse(String nodeId, VersionedValue versionedValue, boolean reachable) {
    }
}
