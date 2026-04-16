package com.codehun7er.benchmark;

import com.codehun7er.common.protocol.ClusterMode;
import com.codehun7er.node.replication.ReplicationMode;
import org.knowm.xchart.BitmapEncoder;
import org.knowm.xchart.CategoryChart;
import org.knowm.xchart.CategoryChartBuilder;
import org.knowm.xchart.style.Styler;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ChartGenerator {
    private static final int PART_A_RUNS = 12;

    public void generateCharts(Path benchmarkDirectoryPath, List<BenchmarkResult> benchmarkResults) throws IOException {
        Files.createDirectories(benchmarkDirectoryPath);
        List<BenchmarkResult> partAResults = benchmarkResults.size() >= PART_A_RUNS
                ? benchmarkResults.subList(0, PART_A_RUNS)
                : benchmarkResults;

        generateThroughputVsRfChart(benchmarkDirectoryPath.resolve("throughput_vs_rf_write_heavy.png"), partAResults, 0.8);
        generateThroughputVsRfChart(benchmarkDirectoryPath.resolve("throughput_vs_rf_read_heavy.png"), partAResults, 0.2);
        generateP95VsRfChart(benchmarkDirectoryPath.resolve("p95_vs_rf_write_heavy.png"), partAResults, 0.8);
        generateP95VsRfChart(benchmarkDirectoryPath.resolve("p95_vs_rf_read_heavy.png"), partAResults, 0.2);
        generateModeComparisonChart(benchmarkDirectoryPath.resolve("mode_comparison_rf3.png"), benchmarkResults);
    }

    private void generateThroughputVsRfChart(Path outputPath, List<BenchmarkResult> benchmarkResults, double putRatio) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("Throughput vs RF putRatio=" + putRatio)
                .xAxisTitle("RF")
                .yAxisTitle("Throughput ops/sec")
                .build();

        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);
        addSeriesForMode(chart, benchmarkResults, putRatio, ReplicationMode.SYNC, true);
        addSeriesForMode(chart, benchmarkResults, putRatio, ReplicationMode.ASYNC, true);
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    private void generateP95VsRfChart(Path outputPath, List<BenchmarkResult> benchmarkResults, double putRatio) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("P95 latency vs RF putRatio=" + putRatio)
                .xAxisTitle("RF")
                .yAxisTitle("P95 ms")
                .build();

        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);
        addSeriesForMode(chart, benchmarkResults, putRatio, ReplicationMode.SYNC, false);
        addSeriesForMode(chart, benchmarkResults, putRatio, ReplicationMode.ASYNC, false);
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    private void generateModeComparisonChart(Path outputPath, List<BenchmarkResult> benchmarkResults) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("RF=3 mode comparison by putRatio")
                .xAxisTitle("Mode")
                .yAxisTitle("Throughput ops/sec")
                .build();

        List<BenchmarkResult> partBResults = benchmarkResults.size() > PART_A_RUNS
                ? benchmarkResults.subList(PART_A_RUNS, benchmarkResults.size())
                : benchmarkResults;

        List<BenchmarkResult> rfThreeResults = partBResults.stream()
                .filter(benchmarkResult -> benchmarkResult.replicationFactor() == 3)
                .collect(Collectors.toList());

        List<String> categories = List.of("async-0.8", "semi-sync-0.8", "sync-0.8", "async-0.2", "semi-sync-0.2", "sync-0.2");
        List<Double> values = new ArrayList<>();

        for (String category : categories) {
            String[] parts = category.split("-");
            double putRatio = Double.parseDouble(parts[parts.length - 1]);
            ReplicationMode mode = switch (parts[0] + (parts.length > 2 ? "-" + parts[1] : "")) {
                case "semi-sync" -> ReplicationMode.SEMI_SYNC;
                case "sync" -> ReplicationMode.SYNC;
                default -> ReplicationMode.ASYNC;
            };

            double throughputValue = rfThreeResults.stream()
                    .filter(benchmarkResult -> benchmarkResult.replicationMode() == mode)
                    .filter(benchmarkResult -> Math.abs(benchmarkResult.putRatio() - putRatio) < 0.001)
                    .mapToDouble(BenchmarkResult::throughputOperationsPerSecond)
                    .findFirst()
                    .orElse(0.0);
            values.add(throughputValue);
        }

        chart.addSeries("throughput", categories, values);
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    public void generateLeaderlessCharts(Path benchmarkDirectoryPath, List<BenchmarkResult> benchmarkResults) throws IOException {
        Files.createDirectories(benchmarkDirectoryPath);

        List<BenchmarkResult> partAResults = benchmarkResults.stream()
                .filter(result -> result.scenarioLabel() != null && result.scenarioLabel().startsWith("partA"))
                .collect(Collectors.toList());
        List<BenchmarkResult> partBResults = benchmarkResults.stream()
                .filter(result -> result.scenarioLabel() != null && result.scenarioLabel().startsWith("partB") && !result.scenarioLabel().contains("restore"))
                .collect(Collectors.toList());
        List<BenchmarkResult> partCResults = benchmarkResults.stream()
                .filter(result -> result.scenarioLabel() != null && result.scenarioLabel().startsWith("partC"))
                .collect(Collectors.toList());

        if (!partAResults.isEmpty()) {
            generateLeaderlessPartAThroughputChart(benchmarkDirectoryPath.resolve("leaderless_partA_throughput.png"), partAResults);
            generateLeaderlessPartAP95Chart(benchmarkDirectoryPath.resolve("leaderless_partA_p95.png"), partAResults);
        }
        if (!partBResults.isEmpty()) {
            generateLeaderlessPartBChart(benchmarkDirectoryPath.resolve("leaderless_partB_strict_vs_sloppy.png"), partBResults);
        }
        if (!partCResults.isEmpty()) {
            generateLeaderlessPartCChart(benchmarkDirectoryPath.resolve("leaderless_partC_recovery.png"), partCResults);
        }
    }

    private void generateLeaderlessPartAThroughputChart(Path outputPath, List<BenchmarkResult> partAResults) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("Leaderless Part A — throughput by (W,R)")
                .xAxisTitle("(W,R)")
                .yAxisTitle("Throughput ops/sec")
                .build();
        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);

        List<String> writeHeavyCategories = new ArrayList<>();
        List<Double> writeHeavyThroughputs = new ArrayList<>();
        List<String> readHeavyCategories = new ArrayList<>();
        List<Double> readHeavyThroughputs = new ArrayList<>();
        for (BenchmarkResult result : partAResults) {
            String category = "(" + result.writeQuorum() + "," + result.readQuorum() + ")";
            if (Math.abs(result.putRatio() - 0.8) < 0.001) {
                writeHeavyCategories.add(category);
                writeHeavyThroughputs.add(result.throughputOperationsPerSecond());
            } else {
                readHeavyCategories.add(category);
                readHeavyThroughputs.add(result.throughputOperationsPerSecond());
            }
        }
        if (!writeHeavyCategories.isEmpty()) {
            chart.addSeries("write-heavy", writeHeavyCategories, writeHeavyThroughputs);
        }
        if (!readHeavyCategories.isEmpty()) {
            chart.addSeries("read-heavy", readHeavyCategories, readHeavyThroughputs);
        }
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    private void generateLeaderlessPartAP95Chart(Path outputPath, List<BenchmarkResult> partAResults) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("Leaderless Part A — p95 latency by (W,R)")
                .xAxisTitle("(W,R)")
                .yAxisTitle("p95 ms")
                .build();
        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);

        List<String> writeHeavyCategories = new ArrayList<>();
        List<Double> writeHeavyLatencies = new ArrayList<>();
        List<String> readHeavyCategories = new ArrayList<>();
        List<Double> readHeavyLatencies = new ArrayList<>();
        for (BenchmarkResult result : partAResults) {
            String category = "(" + result.writeQuorum() + "," + result.readQuorum() + ")";
            if (Math.abs(result.putRatio() - 0.8) < 0.001) {
                writeHeavyCategories.add(category);
                writeHeavyLatencies.add(result.p95Milliseconds());
            } else {
                readHeavyCategories.add(category);
                readHeavyLatencies.add(result.p95Milliseconds());
            }
        }
        if (!writeHeavyCategories.isEmpty()) {
            chart.addSeries("write-heavy", writeHeavyCategories, writeHeavyLatencies);
        }
        if (!readHeavyCategories.isEmpty()) {
            chart.addSeries("read-heavy", readHeavyCategories, readHeavyLatencies);
        }
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    private void generateLeaderlessPartBChart(Path outputPath, List<BenchmarkResult> partBResults) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("Leaderless Part B — strict vs sloppy with one home replica down")
                .xAxisTitle("Mode")
                .yAxisTitle("Throughput ops/sec")
                .build();
        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);

        List<String> categories = new ArrayList<>();
        List<Double> throughputs = new ArrayList<>();
        List<String> hintCategories = new ArrayList<>();
        List<Double> hintCounts = new ArrayList<>();
        for (BenchmarkResult result : partBResults) {
            String modeLabel = result.writeQuorumMode() != null ? result.writeQuorumMode().name().toLowerCase() : "?";
            categories.add(modeLabel);
            throughputs.add(result.throughputOperationsPerSecond());
            hintCategories.add(modeLabel);
            hintCounts.add((double) result.hintsCreatedCount());
        }
        chart.addSeries("throughput", categories, throughputs);
        chart.addSeries("hintsCreated", hintCategories, hintCounts);
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    private void generateLeaderlessPartCChart(Path outputPath, List<BenchmarkResult> partCResults) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("Leaderless Part C — recovery via cluster anti-entropy")
                .xAxisTitle("Scenario")
                .yAxisTitle("Value")
                .build();
        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);

        List<String> categories = new ArrayList<>();
        List<Double> recoveryTimes = new ArrayList<>();
        List<String> recoveredKeyCategories = new ArrayList<>();
        List<Double> recoveredKeyCounts = new ArrayList<>();
        for (BenchmarkResult result : partCResults) {
            categories.add(result.scenarioLabel());
            recoveryTimes.add((double) result.nodeRecoveryTimeMilliseconds());
            recoveredKeyCategories.add(result.scenarioLabel());
            recoveredKeyCounts.add((double) result.antiEntropyRecoveredKeyCount());
        }
        chart.addSeries("recoveryTimeMs", categories, recoveryTimes);
        chart.addSeries("recoveredKeys", recoveredKeyCategories, recoveredKeyCounts);
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    public void generateMultiLeaderCharts(Path benchmarkDirectoryPath, List<BenchmarkResult> benchmarkResults) throws IOException {
        Files.createDirectories(benchmarkDirectoryPath);

        List<BenchmarkResult> topologyResults = benchmarkResults.stream()
                .filter(r -> r.clusterMode() == ClusterMode.MULTI && r.topologyType() != null)
                .collect(Collectors.toList());

        if (!topologyResults.isEmpty()) {
            generateTopologyComparisonChart(benchmarkDirectoryPath.resolve("topology_throughput.png"), topologyResults, true);
            generateTopologyComparisonChart(benchmarkDirectoryPath.resolve("topology_p95.png"), topologyResults, false);
        }

        List<BenchmarkResult> conflictResults = benchmarkResults.stream()
                .filter(r -> r.clusterMode() == ClusterMode.MULTI && Math.abs(r.putRatio() - 1.0) < 0.001)
                .collect(Collectors.toList());

        if (!conflictResults.isEmpty()) {
            generateConflictComparisonChart(benchmarkDirectoryPath.resolve("conflict_comparison.png"), conflictResults);
        }

        generateSingleVsMultiChart(benchmarkDirectoryPath.resolve("single_vs_multi.png"), benchmarkResults);
    }

    private void generateTopologyComparisonChart(Path outputPath, List<BenchmarkResult> topologyResults, boolean throughput) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title(throughput ? "Throughput by Topology" : "P95 Latency by Topology")
                .xAxisTitle("Topology + putRatio")
                .yAxisTitle(throughput ? "Throughput ops/sec" : "P95 ms")
                .build();
        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);

        List<String> categories = new ArrayList<>();
        List<Double> values = new ArrayList<>();

        for (BenchmarkResult result : topologyResults) {
            String label = result.topologyType().name().toLowerCase() + " put=" + String.format("%.1f", result.putRatio());
            categories.add(label);
            values.add(throughput ? result.throughputOperationsPerSecond() : result.p95Milliseconds());
        }

        chart.addSeries(throughput ? "throughput" : "p95", categories, values);
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    private void generateConflictComparisonChart(Path outputPath, List<BenchmarkResult> conflictResults) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("Conflict Intensity: keySpace=5 vs keySpace=10000")
                .xAxisTitle("Key Space")
                .yAxisTitle("Throughput ops/sec")
                .build();
        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);

        List<String> categories = new ArrayList<>();
        List<Double> values = new ArrayList<>();

        for (BenchmarkResult result : conflictResults) {
            categories.add("keySpace=" + result.keySpace());
            values.add(result.throughputOperationsPerSecond());
        }

        chart.addSeries("throughput", categories, values);
        BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
    }

    private void generateSingleVsMultiChart(Path outputPath, List<BenchmarkResult> benchmarkResults) throws IOException {
        CategoryChart chart = new CategoryChartBuilder()
                .width(900)
                .height(600)
                .title("Single-Leader vs Multi-Leader Throughput")
                .xAxisTitle("Configuration")
                .yAxisTitle("Throughput ops/sec")
                .build();
        chart.getStyler().setLegendPosition(Styler.LegendPosition.InsideNW);

        List<String> categories = new ArrayList<>();
        List<Double> values = new ArrayList<>();

        for (BenchmarkResult result : benchmarkResults) {
            String label;
            if (result.clusterMode() == ClusterMode.SINGLE || result.clusterMode() == null) {
                label = "single-" + result.replicationMode().name().toLowerCase() + "-rf" + result.replicationFactor();
            } else {
                label = "multi-" + (result.topologyType() != null ? result.topologyType().name().toLowerCase() : "mesh");
            }
            if (Math.abs(result.putRatio() - 0.8) < 0.001) {
                categories.add(label);
                values.add(result.throughputOperationsPerSecond());
            }
        }

        if (!categories.isEmpty()) {
            chart.addSeries("throughput", categories, values);
            BitmapEncoder.saveBitmap(chart, outputPath.toString(), BitmapEncoder.BitmapFormat.PNG);
        }
    }

    private void addSeriesForMode(CategoryChart chart, List<BenchmarkResult> benchmarkResults, double putRatio, ReplicationMode replicationMode, boolean throughput) {
        List<BenchmarkResult> filteredResults = benchmarkResults.stream()
                .filter(benchmarkResult -> benchmarkResult.replicationMode() == replicationMode)
                .filter(benchmarkResult -> Math.abs(benchmarkResult.putRatio() - putRatio) < 0.001)
                .filter(benchmarkResult -> benchmarkResult.replicationFactor() <= 3)
                .sorted(Comparator.comparingInt(BenchmarkResult::replicationFactor))
                .collect(Collectors.toList());

        Map<Integer, BenchmarkResult> firstByRf = new LinkedHashMap<>();
        for (BenchmarkResult result : filteredResults) {
            firstByRf.putIfAbsent(result.replicationFactor(), result);
        }

        List<Integer> rfValues = new ArrayList<>(firstByRf.keySet());
        List<Double> metricValues = firstByRf.values().stream()
                .map(result -> throughput ? result.throughputOperationsPerSecond() : result.p95Milliseconds())
                .collect(Collectors.toList());

        chart.addSeries(replicationMode.name().toLowerCase(), rfValues, metricValues);
    }
}
