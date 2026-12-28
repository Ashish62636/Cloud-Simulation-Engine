package com.cloudsim.bench;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * CLI entrypoint for running Phase 4B distributed scaling benchmarks and lookahead sweeps.
 */
public final class ScalingBenchCliRunner {

    private ScalingBenchCliRunner() {
    }

    public static void main(String[] args) throws Exception {
        WorkloadTier tier = WorkloadTier.SMALL;
        long seed = 42L;
        List<Integer> workers = new ArrayList<>(List.of(1, 2, 4, 8));
        List<Long> latencies = List.of(25_000L, 50_000L, 100_000L, 250_000L);
        Path markdownOut = null;
        Path csvOut = null;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--tier" -> tier = WorkloadTier.valueOf(args[++i].toUpperCase());
                case "--seed" -> seed = Long.parseLong(args[++i]);
                case "--workers" -> workers = parseIntList(args[++i]);
                case "--latencies" -> latencies = parseLongList(args[++i]);
                case "--out" -> markdownOut = Path.of(args[++i]);
                case "--csv" -> csvOut = Path.of(args[++i]);
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        DistributedScalingBenchmark bench = new DistributedScalingBenchmark();
        List<BenchmarkMeasurement> scaling =
                bench.runScalingSuite(tier, seed, tier.defaultLatencyUs(), workers);
        int sensitivityWorkers = workers.contains(4) ? 4 : workers.get(workers.size() - 1);
        List<BenchmarkMeasurement> sensitivity =
                bench.runLookaheadSensitivity(tier, seed, sensitivityWorkers, latencies);

        String md = BenchmarkReportFormatter.toMarkdown(scaling, sensitivity);
        System.out.println(md);

        if (markdownOut != null) {
            if (markdownOut.getParent() != null) {
                Files.createDirectories(markdownOut.getParent());
            }
            Files.writeString(markdownOut, md, StandardCharsets.UTF_8);
        }

        if (csvOut != null) {
            if (csvOut.getParent() != null) {
                Files.createDirectories(csvOut.getParent());
            }
            List<BenchmarkMeasurement> combined = new ArrayList<>(scaling.size() + sensitivity.size());
            combined.addAll(scaling);
            combined.addAll(sensitivity);
            Files.writeString(csvOut, BenchmarkReportFormatter.toCsv(combined), StandardCharsets.UTF_8);
        }

        boolean allMatch = scaling.stream().allMatch(BenchmarkMeasurement::matchesSingleNodeBaseline)
                && sensitivity.stream().allMatch(BenchmarkMeasurement::matchesSingleNodeBaseline);
        if (!allMatch) {
            throw new IllegalStateException("One or more benchmark runs diverged from single-node baseline");
        }
    }

    private static List<Integer> parseIntList(String s) {
        List<Integer> list = new ArrayList<>();
        for (String part : s.split(",")) {
            list.add(Integer.parseInt(part.trim()));
        }
        return list;
    }

    private static List<Long> parseLongList(String s) {
        List<Long> list = new ArrayList<>();
        for (String part : s.split(",")) {
            list.add(Long.parseLong(part.trim()));
        }
        return list;
    }
}
