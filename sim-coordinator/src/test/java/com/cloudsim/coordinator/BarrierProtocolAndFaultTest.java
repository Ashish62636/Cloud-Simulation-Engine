package com.cloudsim.coordinator;

import com.cloudsim.core.RunConfig;
import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.partition.ScenarioSpec.CloudletInit;
import com.cloudsim.core.partition.ScenarioSpec.HostInit;
import com.cloudsim.core.partition.ScenarioSpec.VmInit;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.Shutdown;
import com.cloudsim.proto.v1.WindowDone;
import com.cloudsim.proto.v1.WindowStart;
import com.cloudsim.worker.PartitionWorkerSession;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BarrierProtocolAndFaultTest {

    @Test
    void fakeWorkerProtocolIgnoresDuplicateAndStaleWindowDoneFrames() throws Exception {
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)),
                List.of(new CloudletInit(3L, "c-1", 2_000L, 1, 0L))
        );

        SimulationEngine baseline = new SimulationEngine(new RunConfig(11L, 1, 10_000L, true));
        baseline.addHost("host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L));
        baseline.submitVm("vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L);
        baseline.submitCloudlet("c-1", 2_000L, 1, 0L);
        SimulationStats expected = baseline.run();

        RunRequest request = RunRequest.of(
                "fake-worker-dup-test",
                new RunConfig(11L, 2, 10_000L, true),
                scenario,
                VmAllocationPolicyType.FIRST_FIT,
                CloudletSchedulerType.FIRST_FIT
        );

        AtomicReference<BarrierRunSession> sessionRef = new AtomicReference<>();
        ExecutorService w0Exec = Executors.newSingleThreadExecutor();
        ExecutorService w1Exec = Executors.newSingleThreadExecutor();
        try {
            FakeWorkerChannel w0 = new FakeWorkerChannel("fake-0", sessionRef, true, w0Exec);
            FakeWorkerChannel w1 = new FakeWorkerChannel("fake-1", sessionRef, false, w1Exec);

            BarrierRunSession session = new BarrierRunSession(request, List.of(w0, w1));
            sessionRef.set(session);

            SimulationStats actual = session.executeBlocking();
            assertThat(actual).isEqualTo(expected);
            assertThat(session.totalWindowsExecuted()).isGreaterThan(0L);
            assertThat(session.duplicateFramesIgnored()).isGreaterThan(0L);
            assertThat(session.staleFramesIgnored()).isGreaterThan(0L);
        } finally {
            w0Exec.shutdownNow();
            w1Exec.shutdownNow();
        }
    }

    @Test
    void missingChunkCausesTimeoutInsteadOfSilentEventLoss() {
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)),
                List.of()
        );
        RunRequest request = new RunRequest(
                "missing-chunk-test",
                new RunConfig(11L, 1, 10_000L, false),
                scenario,
                VmAllocationPolicyType.FIRST_FIT,
                CloudletSchedulerType.FIRST_FIT,
                200L
        );

        AtomicReference<BarrierRunSession> sessionRef = new AtomicReference<>();
        WorkerChannel lossyWorker = new WorkerChannel() {
            @Override
            public String workerPodId() {
                return "lossy-0";
            }

            @Override
            public void sendAssignPartition(AssignPartition msg) {
            }

            @Override
            public void sendWindowStart(WindowStart msg) {
                // Simulate chunk 0 lost and only chunk 1 (isLast=true) delivered
                sessionRef.get().onWindowDone(WindowDone.newBuilder()
                        .setRunId(msg.getRunId())
                        .setPartitionId(0)
                        .setWindowId(msg.getWindowId())
                        .setAttemptId(msg.getAttemptId())
                        .setHasNextLocalEvent(false)
                        .setNextLocalEventTimeUs(Long.MAX_VALUE)
                        .setChunkIndex(1)
                        .setIsLastChunk(true)
                        .build());
            }

            @Override
            public void sendCheckpoint(Checkpoint msg) {
            }

            @Override
            public void sendShutdown(Shutdown msg) {
            }
        };

        BarrierRunSession session = new BarrierRunSession(request, List.of(lossyWorker));
        sessionRef.set(session);

        assertThatThrownBy(session::executeBlocking)
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining("windowId=0");
    }

    @Test
    void workerFailureAbortsSessionImmediately() {
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)),
                List.of()
        );
        RunRequest request = new RunRequest(
                "disconnect-test",
                new RunConfig(11L, 1, 10_000L, false),
                scenario,
                VmAllocationPolicyType.FIRST_FIT,
                CloudletSchedulerType.FIRST_FIT,
                5_000L
        );

        AtomicReference<BarrierRunSession> sessionRef = new AtomicReference<>();
        WorkerChannel failingWorker = new WorkerChannel() {
            @Override
            public String workerPodId() {
                return "failing-0";
            }

            @Override
            public void sendAssignPartition(AssignPartition msg) {
            }

            @Override
            public void sendWindowStart(WindowStart msg) {
                CompletableFuture.runAsync(() ->
                        sessionRef.get().fail(new IllegalStateException("simulated pod crash")));
            }

            @Override
            public void sendCheckpoint(Checkpoint msg) {
            }

            @Override
            public void sendShutdown(Shutdown msg) {
            }
        };

        BarrierRunSession session = new BarrierRunSession(request, List.of(failingWorker));
        sessionRef.set(session);

        assertThatThrownBy(() -> session.executeBlocking())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("simulated pod crash");
    }

    private static final class FakeWorkerChannel implements WorkerChannel {
        private final String podId;
        private final AtomicReference<BarrierRunSession> sessionRef;
        private final boolean injectDuplicatesAndStale;
        private final ExecutorService executor;
        private final PartitionWorkerSession workerSession = new PartitionWorkerSession();

        FakeWorkerChannel(
                String podId,
                AtomicReference<BarrierRunSession> sessionRef,
                boolean injectDuplicatesAndStale,
                ExecutorService executor) {
            this.podId = podId;
            this.sessionRef = sessionRef;
            this.injectDuplicatesAndStale = injectDuplicatesAndStale;
            this.executor = executor;
        }

        @Override
        public String workerPodId() {
            return podId;
        }

        @Override
        public void sendAssignPartition(AssignPartition msg) {
            executor.execute(() -> workerSession.onAssignPartition(msg));
        }

        @Override
        public void sendWindowStart(WindowStart msg) {
            executor.execute(() -> {
                List<WindowDone> frames = workerSession.onWindowStart(msg);
                BarrierRunSession coordinator = sessionRef.get();
                for (WindowDone frame : frames) {
                    if (injectDuplicatesAndStale) {
                        // Wrong runId + stale attemptId + duplicate chunk
                        coordinator.onWindowDone(frame.toBuilder().setRunId("wrong-run").build());
                        coordinator.onWindowDone(frame.toBuilder().setAttemptId(999L).build());
                        coordinator.onWindowDone(frame);
                        coordinator.onWindowDone(frame);
                    } else {
                        coordinator.onWindowDone(frame);
                    }
                }
            });
        }

        @Override
        public void sendCheckpoint(Checkpoint msg) {
        }

        @Override
        public void sendShutdown(Shutdown msg) {
            executor.execute(() -> sessionRef.get().onPartitionSummary(workerSession.onShutdown(msg)));
        }
    }
}
