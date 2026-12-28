package com.cloudsim.coordinator;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

class ObservabilityArtifactsTest {

    @Test
    void grafanaDashboardJsonMatchesSchemaAndCoversAllPlanMetricsWithoutOverlap() throws Exception {
        Path repoRoot = resolveRepoRoot();
        Path dashboardPath = repoRoot.resolve("deploy/grafana/dashboards/cloudsim-overview.json");
        assertThat(dashboardPath).exists();

        String json = Files.readString(dashboardPath, StandardCharsets.UTF_8);
        assertThat(json).contains("\"schemaVersion\": 41");
        assertThat(json).contains("\"uid\": \"cloudsim-overview-v1\"");

        // Verify unique panel IDs 1..10
        Matcher idMatcher = Pattern.compile("\"id\"\\s*:\\s*(\\d+)").matcher(json);
        Set<Integer> ids = new HashSet<>();
        while (idMatcher.find()) {
            assertThat(ids.add(Integer.parseInt(idMatcher.group(1)))).isTrue();
        }
        assertThat(ids).hasSize(10);

        // Verify 24-column grid bounds and no overlapping panel boxes
        Matcher boxMatcher = Pattern.compile(
                "\"gridPos\"\\s*:\\s*\\{\\s*\"x\"\\s*:\\s*(\\d+),\\s*\"y\"\\s*:\\s*(\\d+),\\s*\"w\"\\s*:\\s*(\\d+),\\s*\"h\"\\s*:\\s*(\\d+)\\s*\\}")
                .matcher(json);
        List<int[]> boxes = new java.util.ArrayList<>();
        while (boxMatcher.find()) {
            int x = Integer.parseInt(boxMatcher.group(1));
            int y = Integer.parseInt(boxMatcher.group(2));
            int w = Integer.parseInt(boxMatcher.group(3));
            int h = Integer.parseInt(boxMatcher.group(4));
            assertThat(x).isGreaterThanOrEqualTo(0);
            assertThat(w).isGreaterThan(0);
            assertThat(x + w).isLessThanOrEqualTo(24);
            assertThat(h).isGreaterThan(0);
            for (int[] prev : boxes) {
                boolean overlapX = x < prev[0] + prev[2] && x + w > prev[0];
                boolean overlapY = y < prev[1] + prev[3] && y + h > prev[1];
                assertThat(overlapX && overlapY)
                        .as("Overlapping panels at (%d,%d,%d,%d)", x, y, w, h)
                        .isFalse();
            }
            boxes.add(new int[]{x, y, w, h});
        }
        assertThat(boxes).hasSize(10);

        // Every Section 6 metric must be graphed
        List<String> expectedMetrics = List.of(
                "sim_events_processed_total",
                "sim_events_per_window",
                "sim_event_queue_depth",
                "sim_window_duration_seconds",
                "sim_barrier_wait_seconds",
                "sim_clock_drift",
                "sim_vm_allocation_efficiency",
                "sim_vm_rejections_total",
                "sim_checkpoint_duration_seconds",
                "sim_workers_demand"
        );
        for (String metric : expectedMetrics) {
            assertThat(json).contains(metric);
        }

        // Every histogram_quantile expression must preserve 'le' grouping
        Matcher hqMatcher = Pattern.compile("histogram_quantile\\([^\\n]+").matcher(json);
        int hqCount = 0;
        while (hqMatcher.find()) {
            hqCount++;
            assertThat(hqMatcher.group()).contains("by (le");
        }
        assertThat(hqCount).isGreaterThanOrEqualTo(4);
    }

    @Test
    void prometheusAndGrafanaProvisioningConfigsArePresentAndConsistent() throws Exception {
        Path repoRoot = resolveRepoRoot();
        String promYml = Files.readString(repoRoot.resolve("deploy/prometheus/prometheus.yml"), StandardCharsets.UTF_8);
        String rulesYml = Files.readString(repoRoot.resolve("deploy/prometheus/recording-rules.yml"), StandardCharsets.UTF_8);
        String dsYml = Files.readString(repoRoot.resolve("deploy/grafana/provisioning/datasources/prometheus.yml"), StandardCharsets.UTF_8);
        String dashYml = Files.readString(repoRoot.resolve("deploy/grafana/provisioning/dashboards/dashboards.yml"), StandardCharsets.UTF_8);

        assertThat(promYml).contains("job_name: sim-coordinator");
        assertThat(promYml).contains("job_name: sim-worker");
        assertThat(promYml).contains("action: labeldrop");
        assertThat(promYml).contains("/etc/prometheus/recording-rules.yml");
        assertThat(rulesYml).contains("by (le)");
        assertThat(dsYml).contains("uid: prometheus");
        assertThat(dashYml).contains("/etc/grafana/provisioning/dashboards");
    }

    private static Path resolveRepoRoot() {
        Path cur = Path.of("").toAbsolutePath();
        while (cur != null && !Files.exists(cur.resolve("pom.xml"))
                || (cur != null && !Files.isDirectory(cur.resolve("deploy")))) {
            cur = cur.getParent();
        }
        assertThat(cur).as("Repository root with deploy/ directory").isNotNull();
        return cur;
    }
}
