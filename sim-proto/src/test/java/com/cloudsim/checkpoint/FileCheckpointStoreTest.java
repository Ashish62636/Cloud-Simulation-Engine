package com.cloudsim.checkpoint;

import com.cloudsim.core.Event;
import com.cloudsim.core.EventType;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.PartitionExecutor;
import com.cloudsim.core.partition.PartitionSnapshot;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.RemoteEvent.CloudletDispatch;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.FirstFitCloudletScheduler;
import com.cloudsim.core.scheduler.FirstFitVmAllocationPolicy;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class FileCheckpointStoreTest {

    @TempDir
    Path tempDir;

    @Test
    void roundTripsWorkerSnapshotAndCoordinatorCheckpoint() throws IOException {
        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        WorkloadSpec spec = new WorkloadSpec(
                2,
                new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L),
                3,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                10,
                0L,
                5_000L,
                500L,
                1000L,
                1
        );
        RunConfig config = new RunConfig(11L, 2, 10_000L, true);
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(11L, spec);
        PartitionExecutor broker = new PartitionExecutor(
                config, 0, scenario, new FirstFitVmAllocationPolicy(), new FirstFitCloudletScheduler());
        PartitionExecutor.WindowStepResult step = broker.executeWindow(10_000L, List.of());

        PartitionSnapshot snap = broker.exportSnapshot(1L);
        store.saveWorkerSnapshot("run-1", 0, 1L, snap);
        PartitionSnapshot loadedSnap = store.loadWorkerSnapshot("run-1", 0, 1L);
        assertThat(loadedSnap).isEqualTo(snap);

        List<RemoteEvent> sampleRemote = List.of(
                RemoteEvent.withVm(
                        new Event(15_000L, 0L, 7L, EventType.VM_PLACEMENT_REQUEST, 10L, 5L, 20L),
                        new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L)),
                RemoteEvent.withCloudlet(
                        new Event(20_000L, 0L, 8L, EventType.CLOUDLET_EXEC_REQUEST, 10L, 99L, 5L),
                        new CloudletDispatch(1500L, 1, 100L, 200L)
                )
        );
        CoordinatorCheckpoint coordCkpt = new CoordinatorCheckpoint(
                "run-1",
                1L,
                1L,
                step.nextLocalEventTimeUs(),
                new long[]{step.nextLocalEventTimeUs(), 15_000L},
                List.of(List.of(), sampleRemote)
        );
        store.saveCoordinatorCheckpoint("run-1", 1L, coordCkpt);
        CoordinatorCheckpoint loadedCoord = store.loadCoordinatorCheckpoint("run-1", 1L);

        assertThat(loadedCoord.runId()).isEqualTo("run-1");
        assertThat(loadedCoord.windowId()).isEqualTo(1L);
        assertThat(loadedCoord.attemptId()).isEqualTo(1L);
        assertThat(loadedCoord.nextTStartUs()).isEqualTo(step.nextLocalEventTimeUs());
        assertThat(loadedCoord.nextLocalTimes()).containsExactly(step.nextLocalEventTimeUs(), 15_000L);
        assertThat(loadedCoord.inboundBuffers().get(1)).containsExactlyElementsOf(sampleRemote);
    }

    @Test
    void uncommittedHigherWindowIsIgnoredAndOlderWindowsPrunedAfterCommit() throws IOException {
        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        CoordinatorCheckpoint w10Coord = new CoordinatorCheckpoint(
                "run-2", 10L, 1L, 100_000L, new long[]{100_000L, 110_000L}, List.of(List.of(), List.of()));
        store.saveCoordinatorCheckpoint("run-2", 10L, w10Coord);
        store.commitGlobalMarker(new GlobalCheckpointMarker("run-2", 10L, 1L, 2, 123456L));

        // Simulate crash mid-checkpoint at window 20: coord saved + .tmp left behind, no global-marker-w20.json
        CoordinatorCheckpoint w20Coord = new CoordinatorCheckpoint(
                "run-2", 20L, 1L, 200_000L, new long[]{200_000L, 210_000L}, List.of(List.of(), List.of()));
        store.saveCoordinatorCheckpoint("run-2", 20L, w20Coord);
        Path runDir = tempDir.resolve("run-2");
        Files.writeString(runDir.resolve("global-marker-w20.json.tmp"), "partial");

        Optional<GlobalCheckpointMarker> latest = store.findLatestCommittedMarker("run-2");
        assertThat(latest).isPresent();
        assertThat(latest.get().windowId()).isEqualTo(10L);

        // Once w20 marker commits and we prune < 20, w10 and .tmp are removed while w20 stays
        store.commitGlobalMarker(new GlobalCheckpointMarker("run-2", 20L, 1L, 2, 223456L));
        store.pruneOlderThan("run-2", 20L);

        assertThat(Files.exists(runDir.resolve("coord-buffers-w10.ckpt"))).isFalse();
        assertThat(Files.exists(runDir.resolve("global-marker-w10.json"))).isFalse();
        assertThat(Files.exists(runDir.resolve("global-marker-w20.json.tmp"))).isFalse();
        assertThat(Files.exists(runDir.resolve("coord-buffers-w20.ckpt"))).isTrue();
        assertThat(Files.exists(runDir.resolve("global-marker-w20.json"))).isTrue();
        assertThat(store.findLatestCommittedMarker("run-2")).get()
                .extracting(GlobalCheckpointMarker::windowId)
                .isEqualTo(20L);
    }
}
