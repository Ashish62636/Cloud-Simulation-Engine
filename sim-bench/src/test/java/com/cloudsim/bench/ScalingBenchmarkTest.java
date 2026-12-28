package com.cloudsim.bench;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ScalingBenchmarkTest {

    @Test
    void smokeScalingAndLookaheadSensitivityPreserveEquivalenceAndGenerateReports() throws Exception {
        DistributedScalingBenchmark bench = new DistributedScalingBenchmark();
        List<BenchmarkMeasurement> scaling =
                bench.runScalingSuite(WorkloadTier.SMOKE, 42L, WorkloadTier.SMOKE.defaultLatencyUs(), List.of(1, 2, 4));
        List<BenchmarkMeasurement> sensitivity =
                bench.runLookaheadSensitivity(WorkloadTier.SMOKE, 42L, 2, List.of(10_000L, 100_000L));

        assertThat(scaling).hasSize(4);
        assertThat(scaling).allSatisfy(m -> {
            assertThat(m.matchesSingleNodeBaseline()).isTrue();
            assertThat(m.eventsProcessed()).isGreaterThan(3_500L);
            assertThat(m.throughputEventsPerSec()).isGreaterThan(0.0);
        });

        BenchmarkMeasurement distN2 = scaling.get(2);
        assertThat(distN2.windowsCompleted()).isGreaterThan(0L);
        assertThat(distN2.barrierWaitMs()).isGreaterThan(0.0);
        assertThat(distN2.eventsPerWindow()).isGreaterThan(0.0);

        assertThat(sensitivity).hasSize(2);
        BenchmarkMeasurement smallLookahead = sensitivity.get(0);
        BenchmarkMeasurement largeLookahead = sensitivity.get(1);
        assertThat(smallLookahead.matchesSingleNodeBaseline()).isTrue();
        assertThat(largeLookahead.matchesSingleNodeBaseline()).isTrue();
        assertThat(largeLookahead.eventsPerWindow()).isGreaterThan(smallLookahead.eventsPerWindow());
        assertThat(largeLookahead.windowsCompleted()).isLessThan(smallLookahead.windowsCompleted());

        String markdown = BenchmarkReportFormatter.toMarkdown(scaling, sensitivity);
        assertThat(markdown).contains("Worker Scaling");
        assertThat(markdown).contains("Amdahl Bottleneck & Partitioning Analysis");
        assertThat(markdown).contains("Lookahead Sensitivity");
        assertThat(markdown).contains("xychart-beta");
        assertThat(markdown).doesNotContain("| FAIL |");

        String csv = BenchmarkReportFormatter.toCsv(scaling);
        assertThat(csv.lines().count()).isEqualTo(5L);
    }
}
