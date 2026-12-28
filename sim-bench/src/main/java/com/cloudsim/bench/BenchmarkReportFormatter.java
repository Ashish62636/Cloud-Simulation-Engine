package com.cloudsim.bench;

import java.util.List;
import java.util.Locale;

/**
 * Formats benchmark measurements into Markdown reports (with Amdahl's Law analysis and Mermaid charts)
 * and CSV exports.
 */
public final class BenchmarkReportFormatter {

    private BenchmarkReportFormatter() {
    }

    public static String toCsv(List<BenchmarkMeasurement> rows) {
        StringBuilder sb = new StringBuilder(512);
        sb.append("label,tier,mode,workers,latency_us,wall_ms,events_processed,windows_completed,")
                .append("events_per_window,barrier_wait_ms,barrier_overhead_pct,throughput_eps,")
                .append("speedup_vs_single,parallel_efficiency,matches_single_node,signature\n");
        for (BenchmarkMeasurement m : rows) {
            sb.append(String.format(
                    Locale.ROOT,
                    "%s,%s,%s,%d,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%.3f,%.3f,%s,%s%n",
                    m.label(),
                    m.tier().name(),
                    m.mode(),
                    m.workerCount(),
                    m.latencyUs(),
                    m.wallMs(),
                    m.eventsProcessed(),
                    m.windowsCompleted(),
                    m.eventsPerWindow(),
                    m.barrierWaitMs(),
                    m.barrierOverheadPercent(),
                    m.throughputEventsPerSec(),
                    m.speedupVsSingleNode(),
                    m.parallelEfficiency(),
                    m.matchesSingleNodeBaseline(),
                    m.signatureDigest()
            ));
        }
        return sb.toString();
    }

    public static String toMarkdown(
            List<BenchmarkMeasurement> scalingRows,
            List<BenchmarkMeasurement> sensitivityRows) {
        StringBuilder sb = new StringBuilder(2048);
        sb.append("# Cloud Simulation Engine — Scaling & Lookahead Benchmark Results\n\n");

        if (!scalingRows.isEmpty()) {
            BenchmarkMeasurement ref = scalingRows.get(0);
            sb.append(String.format(
                    Locale.ROOT,
                    "**Tier:** `%s` (%d cloudlets, `latencyUs=%d` us, all distributed digests match single-node baseline: `%s`)%n%n",
                    ref.tier().name(),
                    ref.tier().cloudlets(),
                    ref.latencyUs(),
                    scalingRows.stream().allMatch(BenchmarkMeasurement::matchesSingleNodeBaseline)
            ));
            sb.append("## 1. Worker Scaling (`single-node` vs `N = 1, 2, 4, 8`)\n\n");
            sb.append("| Config | Workers (N) | Wall (ms) | Events | Windows | Events / Window | Barrier Share (%) | Throughput (ev/s) | Speedup | Efficiency | Baseline Match |\n");
            sb.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|\n");
            for (BenchmarkMeasurement m : scalingRows) {
                sb.append(String.format(
                        Locale.ROOT,
                        "| `%s` | %d | %d | %,d | %,d | %.1f | %.1f%% | %,.0f | %.2fx | %.1f%% | %s |%n",
                        m.label(),
                        m.workerCount(),
                        m.wallMs(),
                        m.eventsProcessed(),
                        m.windowsCompleted(),
                        m.eventsPerWindow(),
                        m.barrierOverheadPercent(),
                        m.throughputEventsPerSec(),
                        m.speedupVsSingleNode(),
                        m.parallelEfficiency() * 100.0,
                        m.matchesSingleNodeBaseline() ? "PASS" : "FAIL"
                ));
            }
            sb.append('\n');

            appendAmdahlAnalysis(sb, scalingRows);
            appendThroughputChart(sb, scalingRows);
        }

        if (!sensitivityRows.isEmpty()) {
            sb.append("## 2. Lookahead Sensitivity (`networkLatencyTicks` vs Barrier Overhead)\n\n");
            sb.append("| Lookahead (us) | Workers (N) | Wall (ms) | Windows | Events / Window | Barrier Wait (ms) | Barrier Share (%) | Throughput (ev/s) | Baseline Match |\n");
            sb.append("|---:|---:|---:|---:|---:|---:|---:|---:|:---:|\n");
            for (BenchmarkMeasurement m : sensitivityRows) {
                sb.append(String.format(
                        Locale.ROOT,
                        "| %,d | %d | %d | %,d | %,d | %.1f | %.1f%% | %,.0f | %s |%n",
                        m.latencyUs(),
                        m.workerCount(),
                        m.wallMs(),
                        m.windowsCompleted(),
                        Math.round(m.eventsPerWindow()),
                        m.barrierWaitMs(),
                        m.barrierOverheadPercent(),
                        m.throughputEventsPerSec(),
                        m.matchesSingleNodeBaseline() ? "PASS" : "FAIL"
                ));
            }
            sb.append('\n');
            appendSensitivityChart(sb, sensitivityRows);
        }

        return sb.toString();
    }

    private static void appendAmdahlAnalysis(StringBuilder sb, List<BenchmarkMeasurement> scalingRows) {
        BenchmarkMeasurement bestMulti = null;
        for (BenchmarkMeasurement m : scalingRows) {
            if ("DISTRIBUTED_GRPC".equals(m.mode()) && m.workerCount() >= 2) {
                if (bestMulti == null || m.workerCount() > bestMulti.workerCount()) {
                    bestMulti = m;
                }
            }
        }
        if (bestMulti == null) {
            return;
        }
        double s = Math.max(0.0, Math.min(1.0,
                ((1.0 / bestMulti.speedupVsSingleNode()) - (1.0 / bestMulti.workerCount()))
                        / (1.0 - (1.0 / bestMulti.workerCount()))));
        String theoreticalCap = s > 1e-6
                ? String.format(Locale.ROOT, "%.2fx", 1.0 / s)
                : "linear (no serial bound observed)";

        sb.append("### Amdahl Bottleneck & Partitioning Analysis\n\n");
        sb.append(String.format(
                Locale.ROOT,
                "- At `N = %d`, observed speedup over single-node is `%.2fx` (barrier overhead share: `%.1f%%`).%n",
                bestMulti.workerCount(),
                bestMulti.speedupVsSingleNode(),
                bestMulti.barrierOverheadPercent()
        ));
        sb.append(String.format(
                Locale.ROOT,
                "- Implied serial + synchronization fraction `s ≈ %.3f` (Amdahl ceiling `1/s ≈ %s`) driven by dedicated Partition 0 Broker scheduling and per-window gRPC barrier round trips.%n%n",
                s,
                theoreticalCap
        ));
    }

    private static void appendThroughputChart(StringBuilder sb, List<BenchmarkMeasurement> rows) {
        sb.append("```mermaid\nxychart-beta\n");
        sb.append("  title \"Event Throughput by Configuration (events/sec)\"\n");
        sb.append("  x-axis [");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append('"').append(rows.get(i).label()).append('"');
        }
        sb.append("]\n  y-axis \"Events/sec\" 0 --> ");
        long maxEps = rows.stream()
                .mapToLong(r -> Math.round(r.throughputEventsPerSec() * 1.15))
                .max()
                .orElse(1000L);
        sb.append(Math.max(10L, maxEps)).append("\n  bar [");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append(Math.round(rows.get(i).throughputEventsPerSec()));
        }
        sb.append("]\n```\n\n");
    }

    private static void appendSensitivityChart(StringBuilder sb, List<BenchmarkMeasurement> rows) {
        sb.append("```mermaid\nxychart-beta\n");
        sb.append("  title \"Barrier Overhead Share (%) vs Lookahead (us)\"\n");
        sb.append("  x-axis [");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append('"').append(rows.get(i).latencyUs()).append("us\"");
        }
        sb.append("]\n  y-axis \"Barrier Share (%)\" 0 --> 100\n  line [");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append(String.format(Locale.ROOT, "%.1f", rows.get(i).barrierOverheadPercent()));
        }
        sb.append("]\n```\n\n");
    }
}
