package com.codehun7er.cli.commands;

import com.codehun7er.benchmark.BenchmarkResult;
import com.codehun7er.benchmark.BenchmarkRunner;
import com.codehun7er.cli.state.ControllerClusterState;
import com.codehun7er.common.net.TcpRequestClient;
import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.common.protocol.Envelope;
import com.codehun7er.common.protocol.ErrorCode;
import com.codehun7er.common.protocol.MessageType;
import com.codehun7er.common.protocol.NodeEndpoint;
import com.codehun7er.common.protocol.StatusCode;
import com.codehun7er.common.protocol.TopologyType;
import com.codehun7er.common.protocol.VersionInfo;
import com.codehun7er.common.protocol.WriteQuorumMode;
import com.codehun7er.common.protocol.HintSnapshotEntry;
import com.codehun7er.node.replication.ReplicationMode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class CommandExecutor {
    private final ControllerClusterState controllerClusterState;
    private final ClusterBroadcastService clusterBroadcastService;
    private final TcpRequestClient tcpRequestClient;
    private final BenchmarkRunner benchmarkRunner;

    public CommandExecutor(ControllerClusterState controllerClusterState, ClusterBroadcastService clusterBroadcastService) {
        this.controllerClusterState = controllerClusterState;
        this.clusterBroadcastService = clusterBroadcastService;
        this.tcpRequestClient = new TcpRequestClient(5000);
        this.benchmarkRunner = new BenchmarkRunner(controllerClusterState, clusterBroadcastService);
    }

    public String execute(ParsedCommand parsedCommand) {
        if (parsedCommand.isEmpty()) {
            return "";
        }

        try {
            return switch (parsedCommand.getCommandName()) {
                case "help" -> helpMessage();
                case "addNode" -> handleAddNode(parsedCommand);
                case "removeNode" -> handleRemoveNode(parsedCommand);
                case "listNodes" -> handleListNodes();
                case "setLeader" -> handleSetLeader(parsedCommand);
                case "setReplication" -> handleSetReplication(parsedCommand);
                case "setRF" -> handleSetReplicationFactor(parsedCommand);
                case "setSemiSyncAcks" -> handleSetSemiSyncAcks(parsedCommand);
                case "setReplicationDelayMs" -> handleSetReplicationDelay(parsedCommand);
                case "setMode" -> handleSetMode(parsedCommand);
                case "setTopology" -> handleSetTopology(parsedCommand);
                case "setStarCenter" -> handleSetStarCenter(parsedCommand);
                case "setLeaders" -> handleSetLeaders(parsedCommand);
                case "setHomeReplicas" -> handleSetHomeReplicas(parsedCommand);
                case "setSpareNodes" -> handleSetSpareNodes(parsedCommand);
                case "setQuorum" -> handleSetQuorum(parsedCommand);
                case "setWriteQuorumMode" -> handleSetWriteQuorumMode(parsedCommand);
                case "put" -> handlePut(parsedCommand);
                case "get" -> handleGet(parsedCommand);
                case "dump" -> handleDump(parsedCommand);
                case "getAll" -> handleGetAll(parsedCommand);
                case "clusterDump" -> handleClusterDump();
                case "dumpHints" -> handleDumpHints(parsedCommand);
                case "runHintedHandoff" -> handleRunHintedHandoff(parsedCommand);
                case "showMerkleRoot" -> handleShowMerkleRoot(parsedCommand);
                case "wipeNodeData" -> handleWipeNodeData(parsedCommand);
                case "runAntiEntropyCluster" -> handleRunAntiEntropyCluster();
                case "benchmark" -> handleBenchmark(parsedCommand);
                case "exit", "quit" -> "exit";
                default -> "Unknown command. Use 'help'";
            };
        } catch (Exception exception) {
            return "ERROR: " + exception.getMessage();
        }
    }

    private String helpMessage() {
        return String.join(
                System.lineSeparator(),
                "Commands:",
                "addNode <nodeId> <host> <port>",
                "removeNode <nodeId>",
                "listNodes",
                "setLeader <nodeId>",
                "setReplication async|semi-sync|sync",
                "setRF <int>",
                "setSemiSyncAcks <int>",
                "setReplicationDelayMs <min> <max>",
                "setMode single|multi|leaderless",
                "setTopology mesh|ring|star",
                "setStarCenter <nodeId>",
                "setLeaders <nodeId1> <nodeId2> ...",
                "setHomeReplicas <id1> <id2> <id3> <id4> <id5>",
                "setSpareNodes <id1> <id2>",
                "setQuorum <W> <R>",
                "setWriteQuorumMode strict|sloppy",
                "put <key> <value> [--target <nodeId>] [--client <clientId>]",
                "get <key> [--target <nodeId>] [--client <clientId>]",
                "dump [--target <nodeId>]",
                "getAll <key>",
                "clusterDump",
                "dumpHints [--target <nodeId>]",
                "runHintedHandoff [--target <nodeId>]",
                "showMerkleRoot <nodeId>",
                "wipeNodeData <nodeId>",
                "runAntiEntropyCluster",
                "benchmark run | benchmark multi | benchmark leaderless",
                "exit"
        );
    }

    private String handleAddNode(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 3);
        String nodeId = parsedCommand.getPositionalArguments().get(0);
        String host = parsedCommand.getPositionalArguments().get(1);
        int port = Integer.parseInt(parsedCommand.getPositionalArguments().get(2));
        controllerClusterState.addNode(nodeId, host, port);
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleRemoveNode(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.removeNode(parsedCommand.getPositionalArguments().get(0));
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleListNodes() {
        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        if (nodesById.isEmpty()) {
            return "No nodes";
        }

        List<String> lines = new ArrayList<>();
        ClusterMode clusterMode = controllerClusterState.getClusterMode();
        if (clusterMode == ClusterMode.MULTI) {
            java.util.Set<String> leaderIds = controllerClusterState.getLeaderNodeIds();
            for (NodeEndpoint nodeEndpoint : nodesById.values()) {
                String role = leaderIds.contains(nodeEndpoint.getNodeId()) ? "leader" : "follower";
                lines.add(nodeEndpoint.getNodeId() + " " + nodeEndpoint.getHost() + ":" + nodeEndpoint.getPort() + " " + role);
            }
        } else {
            String leaderNodeId = controllerClusterState.getLeaderNodeId();
            for (NodeEndpoint nodeEndpoint : nodesById.values()) {
                String role = nodeEndpoint.getNodeId().equals(leaderNodeId) ? "leader" : "follower";
                lines.add(nodeEndpoint.getNodeId() + " " + nodeEndpoint.getHost() + ":" + nodeEndpoint.getPort() + " " + role);
            }
        }
        lines.add("mode=" + clusterMode + " topology=" + controllerClusterState.getTopologyType());

        return String.join(System.lineSeparator(), lines);
    }

    private String handleSetLeader(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.setLeader(parsedCommand.getPositionalArguments().get(0));
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetReplication(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        ReplicationMode replicationMode = ReplicationMode.fromCliValue(parsedCommand.getPositionalArguments().get(0));
        controllerClusterState.setReplicationMode(replicationMode);
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetReplicationFactor(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.setReplicationFactor(Integer.parseInt(parsedCommand.getPositionalArguments().get(0)));
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetSemiSyncAcks(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.setSemiSyncAcknowledgements(Integer.parseInt(parsedCommand.getPositionalArguments().get(0)));
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetReplicationDelay(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 2);
        int minimumDelayMilliseconds = Integer.parseInt(parsedCommand.getPositionalArguments().get(0));
        int maximumDelayMilliseconds = Integer.parseInt(parsedCommand.getPositionalArguments().get(1));
        controllerClusterState.setReplicationDelay(minimumDelayMilliseconds, maximumDelayMilliseconds);
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handlePut(ParsedCommand parsedCommand) throws IOException {
        ensurePositionalArgumentCount(parsedCommand, 2);
        String key = parsedCommand.getPositionalArguments().get(0);
        String value = parsedCommand.getPositionalArguments().get(1);
        NodeEndpoint targetEndpoint = resolveTargetEndpoint(parsedCommand, true, key);

        Envelope requestEnvelope = new Envelope();
        requestEnvelope.setRequestId(UUID.randomUUID().toString());
        requestEnvelope.setClientId(parsedCommand.getOptionValueByName().getOrDefault("client", "cli"));
        requestEnvelope.setType(MessageType.CLIENT_PUT);
        requestEnvelope.setKey(key);
        requestEnvelope.setValue(value);

        Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, requestEnvelope);
        return formatResponse(responseEnvelope);
    }

    private String handleGet(ParsedCommand parsedCommand) throws IOException {
        ensurePositionalArgumentCount(parsedCommand, 1);
        String key = parsedCommand.getPositionalArguments().get(0);
        NodeEndpoint targetEndpoint = resolveTargetEndpoint(parsedCommand, false);

        Envelope requestEnvelope = new Envelope();
        requestEnvelope.setRequestId(UUID.randomUUID().toString());
        requestEnvelope.setClientId(parsedCommand.getOptionValueByName().getOrDefault("client", "cli"));
        requestEnvelope.setType(MessageType.CLIENT_GET);
        requestEnvelope.setKey(key);

        Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, requestEnvelope);
        if (responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK) {
            String result = "OK value=" + responseEnvelope.getValue();
            if (responseEnvelope.getVersion() != null) {
                result += " version=" + responseEnvelope.getVersion();
            }
            return result;
        }

        return formatResponse(responseEnvelope);
    }

    private String handleDump(ParsedCommand parsedCommand) throws IOException {
        NodeEndpoint targetEndpoint = resolveTargetEndpoint(parsedCommand, false);

        Envelope requestEnvelope = new Envelope();
        requestEnvelope.setRequestId(UUID.randomUUID().toString());
        requestEnvelope.setClientId("cli");
        requestEnvelope.setType(MessageType.CLIENT_DUMP);

        Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, requestEnvelope);
        if (responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK) {
            return "OK dump=" + responseEnvelope.getDumpData();
        }

        return formatResponse(responseEnvelope);
    }

    private String handleSetMode(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        ClusterMode clusterMode = ClusterMode.fromCliValue(parsedCommand.getPositionalArguments().get(0));
        controllerClusterState.setClusterMode(clusterMode);
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetTopology(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        TopologyType topologyType = TopologyType.fromCliValue(parsedCommand.getPositionalArguments().get(0));
        controllerClusterState.setTopologyType(topologyType);
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetStarCenter(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.setStarCenterNodeId(parsedCommand.getPositionalArguments().get(0));
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetLeaders(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.setLeaders(parsedCommand.getPositionalArguments());
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleGetAll(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        String key = parsedCommand.getPositionalArguments().get(0);
        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        List<String> lines = new ArrayList<>();

        for (NodeEndpoint nodeEndpoint : nodesById.values()) {
            try {
                Envelope requestEnvelope = new Envelope();
                requestEnvelope.setRequestId(UUID.randomUUID().toString());
                requestEnvelope.setClientId("cli");
                requestEnvelope.setType(MessageType.CLIENT_GET);
                requestEnvelope.setKey(key);

                Envelope responseEnvelope = tcpRequestClient.sendRequest(nodeEndpoint, requestEnvelope);
                if (responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK) {
                    String valuePart = "value=" + responseEnvelope.getValue();
                    VersionInfo version = responseEnvelope.getVersion();
                    if (version != null) {
                        valuePart += " version=" + version;
                    }
                    lines.add(nodeEndpoint.getNodeId() + ": " + valuePart);
                } else {
                    lines.add(nodeEndpoint.getNodeId() + ": ERROR " + (responseEnvelope != null ? responseEnvelope.getErrorCode() : "no response"));
                }
            } catch (IOException ioException) {
                lines.add(nodeEndpoint.getNodeId() + ": UNREACHABLE");
            }
        }

        return String.join(System.lineSeparator(), lines);
    }

    private String handleClusterDump() {
        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        List<String> lines = new ArrayList<>();

        for (NodeEndpoint nodeEndpoint : nodesById.values()) {
            try {
                Envelope requestEnvelope = new Envelope();
                requestEnvelope.setRequestId(UUID.randomUUID().toString());
                requestEnvelope.setClientId("cli");
                requestEnvelope.setType(MessageType.CLIENT_DUMP);

                Envelope responseEnvelope = tcpRequestClient.sendRequest(nodeEndpoint, requestEnvelope);
                if (responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK) {
                    lines.add("--- " + nodeEndpoint.getNodeId() + " ---");
                    Map<String, String> dumpData = responseEnvelope.getDumpData();
                    Map<String, VersionInfo> dumpVersions = responseEnvelope.getDumpVersions();
                    if (dumpData != null) {
                        for (Map.Entry<String, String> entry : dumpData.entrySet()) {
                            String line = "  " + entry.getKey() + " = " + entry.getValue();
                            if (dumpVersions != null && dumpVersions.containsKey(entry.getKey())) {
                                line += " " + dumpVersions.get(entry.getKey());
                            }
                            lines.add(line);
                        }
                    }
                    if (dumpData == null || dumpData.isEmpty()) {
                        lines.add("  (empty)");
                    }
                    if (responseEnvelope.getConflictCount() != null || responseEnvelope.getOverwriteCount() != null) {
                        lines.add("  [metrics] conflicts=" + responseEnvelope.getConflictCount()
                                + " overwrites=" + responseEnvelope.getOverwriteCount());
                    }
                } else {
                    lines.add("--- " + nodeEndpoint.getNodeId() + " --- ERROR");
                }
            } catch (IOException ioException) {
                lines.add("--- " + nodeEndpoint.getNodeId() + " --- UNREACHABLE");
            }
        }

        return String.join(System.lineSeparator(), lines);
    }

    private String handleSetHomeReplicas(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.setHomeReplicas(new ArrayList<>(parsedCommand.getPositionalArguments()));
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetSpareNodes(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        controllerClusterState.setSpareNodes(new ArrayList<>(parsedCommand.getPositionalArguments()));
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetQuorum(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 2);
        int writeQuorum = Integer.parseInt(parsedCommand.getPositionalArguments().get(0));
        int readQuorum = Integer.parseInt(parsedCommand.getPositionalArguments().get(1));
        controllerClusterState.setQuorum(writeQuorum, readQuorum);
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleSetWriteQuorumMode(ParsedCommand parsedCommand) {
        ensurePositionalArgumentCount(parsedCommand, 1);
        WriteQuorumMode writeQuorumMode = WriteQuorumMode.fromCliValue(parsedCommand.getPositionalArguments().get(0));
        controllerClusterState.setWriteQuorumMode(writeQuorumMode);
        List<String> failedNodeIds = clusterBroadcastService.broadcastClusterUpdate(controllerClusterState);
        return failedNodeIds.isEmpty() ? "OK" : "OK with unreachable nodes: " + failedNodeIds;
    }

    private String handleDumpHints(ParsedCommand parsedCommand) throws IOException {
        NodeEndpoint targetEndpoint = resolveTargetEndpoint(parsedCommand, false);
        Envelope requestEnvelope = new Envelope();
        requestEnvelope.setRequestId(UUID.randomUUID().toString());
        requestEnvelope.setClientId("cli");
        requestEnvelope.setType(MessageType.CLIENT_DUMP_HINTS);
        Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, requestEnvelope);
        if (responseEnvelope == null || responseEnvelope.getStatus() != StatusCode.OK) {
            return formatResponse(responseEnvelope);
        }
        List<HintSnapshotEntry> hintSnapshot = responseEnvelope.getHintSnapshot();
        if (hintSnapshot == null || hintSnapshot.isEmpty()) {
            return "OK (no hints)";
        }
        List<String> lines = new ArrayList<>();
        lines.add("OK hints=" + hintSnapshot.size());
        for (HintSnapshotEntry entry : hintSnapshot) {
            lines.add("  " + entry.getKey() + " = " + entry.getValue()
                    + " version=" + entry.getVersion()
                    + " intendedHome=" + entry.getIntendedHomeNodeId());
        }
        return String.join(System.lineSeparator(), lines);
    }

    private String handleRunHintedHandoff(ParsedCommand parsedCommand) throws IOException {
        List<String> spareNodeIds = controllerClusterState.getSpareNodeIds();
        if (spareNodeIds.isEmpty()) {
            throw new IllegalArgumentException("No spare nodes configured — hinted handoff is only meaningful in leaderless mode");
        }
        String explicitTargetNodeId = parsedCommand.getOptionValueByName().get("target");
        int totalDelivered = 0;
        int totalFailed = 0;

        for (String spareNodeId : spareNodeIds) {
            NodeEndpoint spareEndpoint = controllerClusterState.getNodeEndpoint(spareNodeId);
            if (spareEndpoint == null) {
                continue;
            }
            Envelope requestEnvelope = new Envelope();
            requestEnvelope.setRequestId(UUID.randomUUID().toString());
            requestEnvelope.setClientId("cli");
            requestEnvelope.setType(MessageType.CLIENT_RUN_HINTED_HANDOFF);
            if (explicitTargetNodeId != null) {
                requestEnvelope.setTargetNodeId(explicitTargetNodeId);
            }
            try {
                Envelope responseEnvelope = tcpRequestClient.sendRequest(spareEndpoint, requestEnvelope);
                if (responseEnvelope != null && responseEnvelope.getStatus() == StatusCode.OK) {
                    if (responseEnvelope.getHintsDelivered() != null) {
                        totalDelivered += responseEnvelope.getHintsDelivered();
                    }
                    if (responseEnvelope.getHintsFailed() != null) {
                        totalFailed += responseEnvelope.getHintsFailed();
                    }
                }
            } catch (IOException unreachableSpareNode) {
                System.err.println("runHintedHandoff: unreachable spare " + spareNodeId + ": " + unreachableSpareNode.getMessage());
            }
        }
        return "OK delivered=" + totalDelivered + " failed=" + totalFailed;
    }

    private String handleShowMerkleRoot(ParsedCommand parsedCommand) throws IOException {
        ensurePositionalArgumentCount(parsedCommand, 1);
        String targetNodeId = parsedCommand.getPositionalArguments().get(0);
        NodeEndpoint targetEndpoint = controllerClusterState.getNodeEndpoint(targetNodeId);
        if (targetEndpoint == null) {
            throw new IllegalArgumentException("Unknown target node: " + targetNodeId);
        }
        Envelope requestEnvelope = new Envelope();
        requestEnvelope.setRequestId(UUID.randomUUID().toString());
        requestEnvelope.setClientId("cli");
        requestEnvelope.setType(MessageType.MERKLE_ROOT_REQUEST);
        Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, requestEnvelope);
        if (responseEnvelope == null || responseEnvelope.getStatus() != StatusCode.OK) {
            return formatResponse(responseEnvelope);
        }
        return "OK merkleRoot=" + responseEnvelope.getMerkleRootHash();
    }

    private String handleWipeNodeData(ParsedCommand parsedCommand) throws IOException {
        ensurePositionalArgumentCount(parsedCommand, 1);
        String targetNodeId = parsedCommand.getPositionalArguments().get(0);
        NodeEndpoint targetEndpoint = controllerClusterState.getNodeEndpoint(targetNodeId);
        if (targetEndpoint == null) {
            throw new IllegalArgumentException("Unknown target node: " + targetNodeId);
        }
        Envelope requestEnvelope = new Envelope();
        requestEnvelope.setRequestId(UUID.randomUUID().toString());
        requestEnvelope.setClientId("cli");
        requestEnvelope.setType(MessageType.CLIENT_WIPE_DATA);
        Envelope responseEnvelope = tcpRequestClient.sendRequest(targetEndpoint, requestEnvelope);
        return formatResponse(responseEnvelope);
    }

    private String handleRunAntiEntropyCluster() throws IOException {
        List<String> homeReplicaNodeIds = controllerClusterState.getHomeReplicaNodeIds();
        if (homeReplicaNodeIds.isEmpty()) {
            throw new IllegalArgumentException("No home replicas configured — anti-entropy is only meaningful in leaderless mode");
        }
        List<String> sortedHomeReplicaNodeIds = new ArrayList<>(homeReplicaNodeIds);
        Collections.sort(sortedHomeReplicaNodeIds);
        NodeEndpoint coordinatorEndpoint = null;
        for (String homeReplicaNodeId : sortedHomeReplicaNodeIds) {
            NodeEndpoint candidate = controllerClusterState.getNodeEndpoint(homeReplicaNodeId);
            if (candidate != null) {
                coordinatorEndpoint = candidate;
                break;
            }
        }
        if (coordinatorEndpoint == null) {
            throw new IllegalArgumentException("No reachable home replica endpoint");
        }
        Envelope requestEnvelope = new Envelope();
        requestEnvelope.setRequestId(UUID.randomUUID().toString());
        requestEnvelope.setClientId("cli");
        requestEnvelope.setType(MessageType.CLIENT_RUN_ANTI_ENTROPY);
        Envelope responseEnvelope = tcpRequestClient.sendRequest(coordinatorEndpoint, requestEnvelope);
        if (responseEnvelope == null || responseEnvelope.getStatus() != StatusCode.OK) {
            return formatResponse(responseEnvelope);
        }
        Integer recoveredKeys = responseEnvelope.getAntiEntropyRecoveredKeys();
        return "OK recoveredKeys=" + (recoveredKeys == null ? 0 : recoveredKeys);
    }

    private String handleBenchmark(ParsedCommand parsedCommand) throws IOException {
        if (parsedCommand.getPositionalArguments().isEmpty()) {
            throw new IllegalArgumentException("Usage: benchmark run | benchmark multi");
        }

        String subCommand = parsedCommand.getPositionalArguments().get(0);
        if ("run".equals(subCommand)) {
            List<BenchmarkResult> benchmarkResults = benchmarkRunner.runMandatoryBenchmarks();
            return "Benchmark completed. Scenarios=" + benchmarkResults.size() + " results=benchmarks/results.csv";
        } else if ("multi".equals(subCommand)) {
            List<BenchmarkResult> benchmarkResults = benchmarkRunner.runMultiLeaderBenchmarks();
            return "Multi-leader benchmark completed. Scenarios=" + benchmarkResults.size() + " results=benchmarks/multi_leader_results.csv";
        } else if ("leaderless".equals(subCommand)) {
            List<BenchmarkResult> benchmarkResults = benchmarkRunner.runLeaderlessBenchmarks();
            return "Leaderless benchmark completed. Scenarios=" + benchmarkResults.size() + " results=benchmarks/leaderless_results.csv";
        } else {
            throw new IllegalArgumentException("Usage: benchmark run | benchmark multi | benchmark leaderless");
        }
    }

    private NodeEndpoint resolveTargetEndpoint(ParsedCommand parsedCommand, boolean preferLeaderForWrite) {
        return resolveTargetEndpoint(parsedCommand, preferLeaderForWrite, null);
    }

    private NodeEndpoint resolveTargetEndpoint(ParsedCommand parsedCommand, boolean preferLeaderForWrite, String key) {
        String targetNodeId = parsedCommand.getOptionValueByName().get("target");
        if (targetNodeId != null) {
            NodeEndpoint explicitTargetEndpoint = controllerClusterState.getNodeEndpoint(targetNodeId);
            if (explicitTargetEndpoint == null) {
                throw new IllegalArgumentException("Unknown target node: " + targetNodeId);
            }

            return explicitTargetEndpoint;
        }

        if (preferLeaderForWrite) {
            if (controllerClusterState.getClusterMode() == ClusterMode.MULTI) {
                java.util.Set<String> leaderIds = controllerClusterState.getLeaderNodeIds();
                if (!leaderIds.isEmpty()) {
                    List<String> leaderList = new ArrayList<>(leaderIds);
                    if (key != null) {
                        int homeIndex = Math.abs(key.hashCode()) % leaderList.size();
                        NodeEndpoint homeLeader = controllerClusterState.getNodeEndpoint(leaderList.get(homeIndex));
                        if (homeLeader != null) {
                            return homeLeader;
                        }
                    }
                    String randomLeaderId = leaderList.get(java.util.concurrent.ThreadLocalRandom.current().nextInt(leaderList.size()));
                    NodeEndpoint leaderEndpoint = controllerClusterState.getNodeEndpoint(randomLeaderId);
                    if (leaderEndpoint != null) {
                        return leaderEndpoint;
                    }
                }
            } else {
                String leaderNodeId = controllerClusterState.getLeaderNodeId();
                NodeEndpoint leaderEndpoint = leaderNodeId == null ? null : controllerClusterState.getNodeEndpoint(leaderNodeId);
                if (leaderEndpoint != null) {
                    return leaderEndpoint;
                }
            }
        }

        Map<String, NodeEndpoint> nodesById = controllerClusterState.getNodesByIdSnapshot();
        if (nodesById.isEmpty()) {
            throw new IllegalArgumentException("No nodes configured");
        }

        return nodesById.values().iterator().next();
    }

    private String formatResponse(Envelope responseEnvelope) {
        if (responseEnvelope == null) {
            return "ERROR: empty response";
        }

        if (responseEnvelope.getStatus() == StatusCode.OK) {
            return "OK";
        }

        StringBuilder stringBuilder = new StringBuilder();
        stringBuilder.append("ERROR ").append(responseEnvelope.getErrorCode());
        if (responseEnvelope.getErrorMessage() != null) {
            stringBuilder.append(" message=").append(responseEnvelope.getErrorMessage());
        }

        if ((responseEnvelope.getErrorCode() == ErrorCode.NOT_LEADER || responseEnvelope.getErrorCode() == ErrorCode.NOT_LEADER_FOR_WRITE)
                && responseEnvelope.getLeaderNodeId() != null) {
            stringBuilder.append(" leaderNodeId=").append(responseEnvelope.getLeaderNodeId());
        }

        return stringBuilder.toString();
    }

    private void ensurePositionalArgumentCount(ParsedCommand parsedCommand, int requiredCount) {
        if (parsedCommand.getPositionalArguments().size() < requiredCount) {
            throw new IllegalArgumentException("Not enough arguments for command: " + parsedCommand.getCommandName());
        }
    }
}
