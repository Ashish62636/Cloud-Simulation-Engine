package com.cloudsim.worker;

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
import com.cloudsim.proto.v1.ProtoCodec;
import com.cloudsim.proto.v1.WindowDone;
import com.cloudsim.proto.v1.WindowStart;
import org.junit.jupiter.api.Test;

import java.util.List;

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
}
