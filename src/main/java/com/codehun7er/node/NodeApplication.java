package com.codehun7er.node;

import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.node.clock.LamportClock;
import com.codehun7er.node.leaderless.LeaderlessReplicationCoordinator;
import com.codehun7er.node.leaderless.NodeDataWiper;
import com.codehun7er.node.leaderless.hint.HintStore;
import com.codehun7er.node.leaderless.hint.HintedHandoffService;
import com.codehun7er.node.leaderless.merkle.ClusterAntiEntropyService;
import com.codehun7er.node.replication.MultiLeaderReplicationCoordinator;
import com.codehun7er.node.replication.PendingReplicationQueue;
import com.codehun7er.node.replication.ReplicationCoordinator;
import com.codehun7er.node.replication.ReplicationRetryWorker;
import com.codehun7er.node.replication.SingleLeaderReplicationCoordinator;
import com.codehun7er.node.replication.TopologyRouter;
import com.codehun7er.node.server.NodeRequestRouter;
import com.codehun7er.node.server.NodeServer;
import com.codehun7er.node.server.handlers.ClientDumpHandler;
import com.codehun7er.node.server.handlers.ClientGetHandler;
import com.codehun7er.node.server.handlers.ClientDumpHintsHandler;
import com.codehun7er.node.server.handlers.ClientPutHandler;
import com.codehun7er.node.server.handlers.ClientRunAntiEntropyHandler;
import com.codehun7er.node.server.handlers.ClientResetMetricsHandler;
import com.codehun7er.node.server.handlers.ClientRunHintedHandoffHandler;
import com.codehun7er.node.server.handlers.ClientWipeDataHandler;
import com.codehun7er.node.server.handlers.ClusterUpdateHandler;
import com.codehun7er.node.server.handlers.HintedHandoffTransferHandler;
import com.codehun7er.node.server.handlers.MerkleDiffRequestHandler;
import com.codehun7er.node.server.handlers.MerkleRecordsTransferHandler;
import com.codehun7er.node.server.handlers.MerkleRootRequestHandler;
import com.codehun7er.node.server.handlers.ReadQueryHandler;
import com.codehun7er.node.server.handlers.ReplicationPutHandler;
import com.codehun7er.node.server.handlers.ReplicationWriteHandler;
import com.codehun7er.node.state.NodeRuntimeState;
import com.codehun7er.node.storage.KeyValueStore;
import com.codehun7er.node.storage.SeenOperationRegistry;
import com.codehun7er.node.storage.VersionedKeyValueStore;

import java.io.IOException;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class NodeApplication {
    private final NodeRuntimeState nodeRuntimeState;
    private final NodeServer nodeServer;
    private final Map<ClusterMode, ReplicationCoordinator> replicationCoordinatorByClusterMode;
    private final ReplicationRetryWorker replicationRetryWorker;
    private final SeenOperationRegistry seenOperationRegistry;
    private final ScheduledExecutorService seenOperationCleanupScheduledExecutorService;
    private final HintStore hintStore;
    private final HintedHandoffService hintedHandoffService;
    private final VersionedKeyValueStore versionedKeyValueStoreForTestAccess;

    public NodeApplication(String nodeId, String host, int port) {
        NodeEndpoint localEndpoint = new NodeEndpoint(nodeId, host, port);
        this.nodeRuntimeState = new NodeRuntimeState(nodeId, localEndpoint);
        KeyValueStore keyValueStore = new KeyValueStore();
        VersionedKeyValueStore versionedKeyValueStore = new VersionedKeyValueStore();
        this.versionedKeyValueStoreForTestAccess = versionedKeyValueStore;
        LamportClock lamportClock = new LamportClock();
        this.seenOperationRegistry = new SeenOperationRegistry(Duration.ofMinutes(5));
        PendingReplicationQueue pendingReplicationQueue = new PendingReplicationQueue();

        SingleLeaderReplicationCoordinator singleLeaderReplicationCoordinator =
                new SingleLeaderReplicationCoordinator(nodeRuntimeState, keyValueStore, pendingReplicationQueue, seenOperationRegistry);
        this.replicationRetryWorker = new ReplicationRetryWorker(pendingReplicationQueue, singleLeaderReplicationCoordinator);

        TopologyRouter topologyRouter = new TopologyRouter(nodeRuntimeState);
        MultiLeaderReplicationCoordinator multiLeaderReplicationCoordinator = new MultiLeaderReplicationCoordinator(
                nodeRuntimeState, versionedKeyValueStore, lamportClock, topologyRouter, seenOperationRegistry);

        this.hintStore = new HintStore();
        this.hintedHandoffService = new HintedHandoffService(nodeRuntimeState, hintStore);
        LeaderlessReplicationCoordinator leaderlessReplicationCoordinator = new LeaderlessReplicationCoordinator(
                nodeRuntimeState, versionedKeyValueStore, lamportClock, seenOperationRegistry, hintStore);
        ClusterAntiEntropyService clusterAntiEntropyService = new ClusterAntiEntropyService(nodeRuntimeState);
        NodeDataWiper nodeDataWiper = new NodeDataWiper(keyValueStore, versionedKeyValueStore, hintStore, seenOperationRegistry);

        Map<ClusterMode, ReplicationCoordinator> coordinatorsByMode = new EnumMap<>(ClusterMode.class);
        coordinatorsByMode.put(ClusterMode.SINGLE, singleLeaderReplicationCoordinator);
        coordinatorsByMode.put(ClusterMode.MULTI, multiLeaderReplicationCoordinator);
        coordinatorsByMode.put(ClusterMode.LEADERLESS, leaderlessReplicationCoordinator);
        this.replicationCoordinatorByClusterMode = coordinatorsByMode;

        NodeRequestRouter nodeRequestRouter = new NodeRequestRouter();
        nodeRequestRouter.registerHandler(MessageType.CLIENT_PUT, new ClientPutHandler(replicationCoordinatorByClusterMode, nodeRuntimeState));
        nodeRequestRouter.registerHandler(MessageType.CLIENT_GET, new ClientGetHandler(replicationCoordinatorByClusterMode, nodeRuntimeState));
        nodeRequestRouter.registerHandler(MessageType.CLIENT_DUMP, new ClientDumpHandler(replicationCoordinatorByClusterMode, nodeRuntimeState));
        nodeRequestRouter.registerHandler(MessageType.REPL_PUT, new ReplicationPutHandler(nodeRuntimeState, replicationCoordinatorByClusterMode));
        nodeRequestRouter.registerHandler(MessageType.REPL_WRITE, new ReplicationWriteHandler(nodeRuntimeState, leaderlessReplicationCoordinator));
        nodeRequestRouter.registerHandler(MessageType.READ_QUERY, new ReadQueryHandler(versionedKeyValueStore, nodeRuntimeState));
        nodeRequestRouter.registerHandler(MessageType.HINTED_HANDOFF_TRANSFER, new HintedHandoffTransferHandler(nodeRuntimeState, hintStore, seenOperationRegistry));
        nodeRequestRouter.registerHandler(MessageType.MERKLE_ROOT_REQUEST, new MerkleRootRequestHandler(versionedKeyValueStore, nodeRuntimeState));
        nodeRequestRouter.registerHandler(MessageType.MERKLE_DIFF_REQUEST, new MerkleDiffRequestHandler(versionedKeyValueStore, nodeRuntimeState));
        nodeRequestRouter.registerHandler(MessageType.MERKLE_RECORDS_TRANSFER, new MerkleRecordsTransferHandler(versionedKeyValueStore, nodeRuntimeState));
        nodeRequestRouter.registerHandler(MessageType.CLIENT_DUMP_HINTS, new ClientDumpHintsHandler(nodeRuntimeState, hintStore));
        nodeRequestRouter.registerHandler(MessageType.CLIENT_RUN_HINTED_HANDOFF, new ClientRunHintedHandoffHandler(nodeRuntimeState, hintedHandoffService));
        nodeRequestRouter.registerHandler(MessageType.CLIENT_WIPE_DATA, new ClientWipeDataHandler(nodeRuntimeState, nodeDataWiper));
        nodeRequestRouter.registerHandler(MessageType.CLIENT_RUN_ANTI_ENTROPY, new ClientRunAntiEntropyHandler(nodeRuntimeState, clusterAntiEntropyService));
        nodeRequestRouter.registerHandler(MessageType.CLIENT_RESET_METRICS, new ClientResetMetricsHandler(nodeRuntimeState, versionedKeyValueStore));
        nodeRequestRouter.registerHandler(MessageType.CLUSTER_UPDATE, new ClusterUpdateHandler(nodeRuntimeState));
        this.nodeServer = new NodeServer(port, nodeRequestRouter);

        this.seenOperationCleanupScheduledExecutorService = Executors.newSingleThreadScheduledExecutor();
    }

    public void start() throws IOException {
        nodeServer.start();
        replicationRetryWorker.start();
        seenOperationCleanupScheduledExecutorService.scheduleAtFixedRate(
                seenOperationRegistry::cleanupExpiredOperationIds,
                30,
                30,
                TimeUnit.SECONDS
        );
    }

    public void stop() {
        seenOperationCleanupScheduledExecutorService.shutdownNow();
        replicationRetryWorker.stop();
        for (ReplicationCoordinator replicationCoordinator : replicationCoordinatorByClusterMode.values()) {
            replicationCoordinator.shutdown();
        }
        nodeServer.stop();
    }

    public NodeRuntimeState getNodeRuntimeState() {
        return nodeRuntimeState;
    }

    public HintStore getHintStore() {
        return hintStore;
    }

    public HintedHandoffService getHintedHandoffService() {
        return hintedHandoffService;
    }

    public VersionedKeyValueStore getVersionedKeyValueStoreForTest() {
        return versionedKeyValueStoreForTestAccess;
    }
}
