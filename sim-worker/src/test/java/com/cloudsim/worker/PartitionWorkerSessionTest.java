package com.cloudsim.worker;

import com.cloudsim.checkpoint.FileCheckpointStore;
import com.cloudsim.core.Event;
import com.cloudsim.core.EventType;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.partition.ScenarioSpec.HostInit;
import com.cloudsim.core.partition.ScenarioSpec.VmInit;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.CheckpointAck;
import com.cloudsim.proto.v1.ProtoCodec;
import com.cloudsim.proto.v1.RestoreAck;
import com.cloudsim.proto.v1.RestorePartition;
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
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionWorkerSessionTest {

    @Test
    void reassemblesMultiChunkWindowStartAndReplaysDuplicateIdempotently() {
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)),
                List.of()
        );
        AssignPartition assign = ProtoCodec.toAssignPartition(
                "worker-session-test",
                0,
                new RunConfig(1L, 2, 10_000L, false),
                scenario,
                VmAllocationPolicyType.FIRST_FIT,
                CloudletSchedulerType.FIRST_FIT
        );

        PartitionWorkerSession session = new PartitionWorkerSession();
        session.onAssignPartition(assign);

        WindowStart chunk0 = WindowStart.newBuilder()
                .setRunId("worker-session-test")
                .setWindowId(0L)
                .setAttemptId(1L)
                .setTStartUs(0L)
                .setTEndUs(10_000L)
                .setChunkIndex(0)
                .setIsLastChunk(false)
                .build();
        assertThat(session.onWindowStart(chunk0)).isEmpty();

        WindowStart chunk1 = chunk0.toBuilder()
                .setChunkIndex(1)
                .setIsLastChunk(true)
                .build();
        List<WindowDone> firstDone = session.onWindowStart(chunk1);
        assertThat(firstDone).hasSize(1);
        assertThat(firstDone.get(0).getOutgoingEventsCount()).isEqualTo(1);
        assertThat(firstDone.get(0).getOutgoingEvents(0).getType())
                .isEqualTo(ProtoCodec.toProto(EventType.VM_PLACEMENT_REQUEST));

        // Duplicate delivery of the completed window returns the cached frames without re-executing
        List<WindowDone> replayed = session.onWindowStart(chunk1);
        assertThat(replayed).isEqualTo(firstDone);
    }

    @Test
    void chunkListSplitsLargeBatchesAndPreservesEmptyCase() {
        assertThat(ProtoCodec.chunkList(List.of(), 10_000)).hasSize(1);
        List<Event> three = List.of(
                new Event(1L, 0L, 0L, EventType.VM_CREATE, 0L, 1L, 0L),
                new Event(2L, 0L, 1L, EventType.VM_CREATE, 0L, 2L, 0L),
                new Event(3L, 0L, 2L, EventType.VM_CREATE, 0L, 3L, 0L)
        );
        assertThat(ProtoCodec.chunkList(three, 2)).hasSize(2);
    }

    @Test
    void checkpointAndRestorePartitionRoundTripsSnapshotState(@TempDir Path tempDir) {
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)),
                List.of()
        );
        AssignPartition assign = ProtoCodec.toAssignPartition(
                "ckpt-worker-test",
                0,
                new RunConfig(1L, 2, 10_000L, false),
                scenario,
                VmAllocationPolicyType.FIRST_FIT,
                CloudletSchedulerType.FIRST_FIT
        );

        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        PartitionWorkerSession original = new PartitionWorkerSession(store);
        original.onAssignPartition(assign);
        original.onWindowStart(WindowStart.newBuilder()
                .setRunId("ckpt-worker-test")
                .setWindowId(0L)
                .setAttemptId(1L)
                .setTStartUs(0L)
                .setTEndUs(10_000L)
                .setChunkIndex(0)
                .setIsLastChunk(true)
                .build());

        CheckpointAck ckptAck = original.onCheckpoint(Checkpoint.newBuilder()
                .setRunId("ckpt-worker-test")
                .setWindowId(0L)
                .build());
        assertThat(ckptAck.getSuccess()).isTrue();

        PartitionWorkerSession replacement = new PartitionWorkerSession(store);
        replacement.onAssignPartition(assign);
        RestoreAck restoreAck = replacement.onRestorePartition(RestorePartition.newBuilder()
                .setRunId("ckpt-worker-test")
                .setPartitionId(0)
                .setWindowId(0L)
                .setAttemptId(2L)
                .build());
        assertThat(restoreAck.getSuccess()).isTrue();
        assertThat(replacement.lastCompletedWindowId()).isEqualTo(0L);
    }

    @Test
    void workerHttpEndpointExposesHealthReadyAndDrainTransitions() throws Exception {
        AtomicBoolean ready = new AtomicBoolean(true);
        AtomicBoolean drained = new AtomicBoolean(false);
        try (WorkerHttpEndpoint endpoint = new WorkerHttpEndpoint(
                0, ready::get, () -> drained.set(true))) {
            endpoint.start();
            HttpClient client = HttpClient.newHttpClient();
            URI base = URI.create("http://localhost:" + endpoint.port());

            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/healthz")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/readyz")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);

            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/drain"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
            assertThat(drained.get()).isTrue();
            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/readyz")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(503);
        }
    }
}
