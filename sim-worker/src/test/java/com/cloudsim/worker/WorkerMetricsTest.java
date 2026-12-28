package com.cloudsim.worker;

import com.cloudsim.checkpoint.FileCheckpointStore;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.PartitionExecutor;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.partition.ScenarioSpec.CloudletInit;
import com.cloudsim.core.partition.ScenarioSpec.HostInit;
import com.cloudsim.core.partition.ScenarioSpec.VmInit;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.ProtoCodec;
import com.cloudsim.proto.v1.WindowDone;
import com.cloudsim.proto.v1.WindowStart;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerMetricsTest {

    @TempDir
    Path tempDir;

    @Test
    void workerExposesAllPlanMetricsAtHttpEndpointWithoutRunIdCardinality() throws Exception {
        // Single-partition scenario (N=1) so Broker + Host run together and VM rejection is observed locally
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(
                        new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L),
                        new VmInit(3L, "vm-1", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L),
                        new VmInit(4L, "vm-overcommit", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)
                ),
                List.of(new CloudletInit(5L, "c-0", 5_000L, 1, 10_000L))
        );
        AssignPartition assign = ProtoCodec.toAssignPartition(
                "worker-metrics-run",
                0,
                new RunConfig(7L, 1, 10_000L, false),
                scenario,
                VmAllocationPolicyType.FIRST_FIT,
                CloudletSchedulerType.FIRST_FIT
        );

        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        WorkerMetrics metrics = new WorkerMetrics();
        PartitionWorkerSession session = new PartitionWorkerSession(store, metrics);

        try (WorkerHttpEndpoint http = new WorkerHttpEndpoint(0, () -> true, () -> { }, metrics::scrape)) {
            http.start();
            session.onAssignPartition(assign);

            for (long w = 0; w < 5; w++) {
                List<WindowDone> frames = session.onWindowStart(WindowStart.newBuilder()
                        .setRunId("worker-metrics-run")
                        .setWindowId(w)
                        .setAttemptId(1L)
                        .setTStartUs(w * 10_000L)
                        .setTEndUs((w + 1L) * 10_000L)
                        .setChunkIndex(0)
                        .setIsLastChunk(true)
                        .build());
                assertThat(frames).isNotEmpty();
            }

            assertThat(session.onCheckpoint(Checkpoint.newBuilder()
                    .setRunId("worker-metrics-run")
                    .setWindowId(4L)
                    .build()).getSuccess()).isTrue();

            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> resp = client.send(
                    HttpRequest.newBuilder(URI.create("http://localhost:" + http.port() + "/metrics"))
                            .GET()
                            .build(),
                    HttpResponse.BodyHandlers.ofString());

            assertThat(resp.statusCode()).isEqualTo(200);
            String body = resp.body();
            assertThat(body).contains("sim_events_processed_total");
            assertThat(body).contains("sim_event_queue_depth");
            assertThat(body).contains("sim_window_duration_seconds_bucket{le=\"+Inf\"}");
            assertThat(body).contains("sim_clock_drift");
            assertThat(body).contains("sim_vm_allocation_efficiency");
            assertThat(body).contains("sim_vm_rejections_total 1.0");
            assertThat(body).contains("sim_checkpoint_duration_seconds_bucket{le=\"+Inf\"}");
            assertThat(body).doesNotContain("run_id=");
            assertThat(body).doesNotContain("worker-metrics-run");
        }
    }
}
