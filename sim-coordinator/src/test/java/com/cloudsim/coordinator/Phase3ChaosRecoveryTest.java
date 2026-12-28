package com.cloudsim.coordinator;

import com.cloudsim.checkpoint.FileCheckpointStore;
import com.cloudsim.checkpoint.GlobalCheckpointMarker;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.BestFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.RoundRobinCloudletScheduler;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.core.workload.WorkloadGenerator;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import com.cloudsim.proto.v1.CoordinatorMessage;
import com.cloudsim.proto.v1.RegisterWorker;
import com.cloudsim.proto.v1.SimulationCoordinatorServiceGrpc;
import com.cloudsim.proto.v1.WorkerMessage;
import com.cloudsim.proto.v1.WorkerStatusProto;
import com.cloudsim.worker.WorkerGrpcClient;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Phase3ChaosRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void workerCrashMidRunRecoversFromCommittedCheckpointAndMatchesBaselineSignature() throws Exception {
        long seed = 31337L;
        WorkloadSpec spec = new WorkloadSpec(
                4,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                8,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                120,
                0L,
                25_000L,
                400L,
                3500L,
                1
        );

        SimulationEngine baseline = new SimulationEngine(
                new RunConfig(seed, 1, 10_000L, true),
                new BestFitVmAllocationPolicy(),
                new RoundRobinCloudletScheduler());
        WorkloadGenerator.populate(baseline, spec);
        SimulationStats expected = baseline.run();

        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(seed, spec);
        RunRequest request = new RunRequest(
                "chaos-crash-run",
                new RunConfig(seed, 4, 10_000L, true),
                scenario,
                VmAllocationPolicyType.BEST_FIT,
                CloudletSchedulerType.ROUND_ROBIN,
                10_000L,
                1L, // checkpoint every window so at least one commit lands deterministically mid-run
                3
        );

        List<WorkerGrpcClient> workers = new ArrayList<>();
        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), store, 8, 10_000L)) {
            server.start();
            for (int i = 0; i < 4; i++) {
                workers.add(startWorker("pod-" + i, server.port(), store, 500L));
            }

            CompletableFuture<SimulationStats> future = server.submitRun(request);

            // Wait for at least one committed checkpoint before killing worker 2 mid-run
            long deadline = System.currentTimeMillis() + 10_000L;
            Optional<GlobalCheckpointMarker> committed = Optional.empty();
            while (System.currentTimeMillis() < deadline) {
                committed = store.findLatestCommittedMarker(request.runId());
                if (committed.isPresent()) {
                    break;
                }
                if (future.isDone()) {
                    break;
                }
                Thread.sleep(5L);
            }
            assertThat(committed).isPresent();

            // Simulate sudden pod termination (OOM / SIGKILL)
            workers.get(2).close();

            // Demand must remain 4 (3 surviving busy/held + 1 missing recovery slot) until replacement joins
            Thread.sleep(50L);
            if (!future.isDone()) {
                assertThat(server.service().workersDemand()).isEqualTo(4);
            }

            WorkerGrpcClient replacement = startWorker("pod-replacement-4", server.port(), store, 500L);
            workers.add(replacement);

            SimulationStats recovered = future.get(30, TimeUnit.SECONDS);
            assertThat(recovered).isEqualTo(expected);
            assertThat(recovered.signature()).isEqualTo(expected.signature());

            RunRecord rec = server.service().findRun(request.runId()).orElseThrow();
            assertThat(rec.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(rec.recoveryAttempts()).isGreaterThanOrEqualTo(1);
            assertThat(server.service().workersDemand()).isZero();
        } finally {
            closeAll(workers);
        }
    }

    @Test
    void submitRunRejectsWorkerCountExceedingMaxReplicasWithoutBlockingValidRuns() throws Exception {
        WorkloadSpec spec = smallWorkload();
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(9L, spec);

        List<WorkerGrpcClient> workers = new ArrayList<>();
        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), null, 4, 10_000L)) {
            server.start();
            for (int i = 0; i < 2; i++) {
                workers.add(startWorker("w-" + i, server.port(), null, 500L));
            }

            RunRequest invalid = RunRequest.of(
                    "too-big-run",
                    new RunConfig(9L, 8, 10_000L, false),
                    scenario,
                    VmAllocationPolicyType.FIRST_FIT,
                    CloudletSchedulerType.FIRST_FIT
            );
            CompletableFuture<SimulationStats> rejectedFut = server.submitRun(invalid);
            assertThat(rejectedFut).isCompletedExceptionally();
            assertThatThrownBy(rejectedFut::get)
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class);

            assertThat(server.service().findRun("too-big-run"))
                    .get()
                    .extracting(RunRecord::status)
                    .isEqualTo(RunStatus.REJECTED);
            assertThat(server.service().workersDemand()).isZero();
            assertThat(server.service().metricsSnapshot().rejectedRunsTotal()).isEqualTo(1L);

            RunRequest valid = RunRequest.of(
                    "valid-2w",
                    new RunConfig(9L, 2, 10_000L, false),
                    scenario,
                    VmAllocationPolicyType.FIRST_FIT,
                    CloudletSchedulerType.FIRST_FIT
            );
            SimulationStats stats = server.submitRun(valid).get(15, TimeUnit.SECONDS);
            assertThat(stats.completedCloudlets()).isEqualTo(20);
        } finally {
            closeAll(workers);
        }
    }

    @Test
    void heartbeatTimeoutFailsStalledWorkerAndRecoversWithHealthyReplacement() throws Exception {
        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        WorkloadSpec spec = smallWorkload();
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(71L, spec);

        List<WorkerGrpcClient> healthyWorkers = new ArrayList<>();
        ManagedChannel stalledChannel = null;
        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), store, 4, 300L)) {
            server.start();

            // One healthy worker + one raw silent gRPC worker that stalls after AssignPartition
            healthyWorkers.add(startWorker("healthy-0", server.port(), store, 100L));

            stalledChannel = ManagedChannelBuilder.forAddress("localhost", server.port())
                    .usePlaintext()
                    .build();
            CountDownLatch stalledReceivedWork = new CountDownLatch(1);
            StreamObserver<WorkerMessage> silentReq = SimulationCoordinatorServiceGrpc.newStub(stalledChannel)
                    .runSimulation(new StreamObserver<>() {
                        @Override
                        public void onNext(CoordinatorMessage value) {
                            if (value.hasWindowStart()) {
                                stalledReceivedWork.countDown();
                            }
                        }

                        @Override
                        public void onError(Throwable t) {
                        }

                        @Override
                        public void onCompleted() {
                        }
                    });
            silentReq.onNext(WorkerMessage.newBuilder()
                    .setRegisterWorker(RegisterWorker.newBuilder()
                            .setWorkerPodId("stalled-pod")
                            .setStatus(WorkerStatusProto.WORKER_STATUS_IDLE)
                            .build())
                    .build());

            RunRequest req = new RunRequest(
                    "hb-timeout-run",
                    new RunConfig(71L, 2, 10_000L, false),
                    scenario,
                    VmAllocationPolicyType.FIRST_FIT,
                    CloudletSchedulerType.FIRST_FIT,
                    5_000L,
                    1L,
                    2
            );
            CompletableFuture<SimulationStats> future = server.submitRun(req);
            assertThat(stalledReceivedWork.await(5, TimeUnit.SECONDS)).isTrue();

            // Wait for heartbeat timeout to kick stalled-pod out and enter recovery
            Thread.sleep(600L);
            assertThat(server.service().metricsSnapshot().recoveryAttemptsTotal()).isGreaterThanOrEqualTo(1L);

            healthyWorkers.add(startWorker("healthy-replacement", server.port(), store, 100L));
            SimulationStats stats = future.get(20, TimeUnit.SECONDS);
            assertThat(stats.completedCloudlets()).isEqualTo(20);
        } finally {
            closeAll(healthyWorkers);
            if (stalledChannel != null) {
                stalledChannel.shutdownNow();
            }
        }
    }

    @Test
    void httpServerServesDemandPrometheusMetricsAndRunApi() throws Exception {
        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        List<WorkerGrpcClient> workers = new ArrayList<>();
        try (CoordinatorGrpcServer grpc = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), store, 4, 10_000L);
             CoordinatorHttpServer http = new CoordinatorHttpServer(0, grpc.service())) {
            grpc.start();
            http.start();

            HttpClient client = HttpClient.newHttpClient();
            URI base = URI.create("http://localhost:" + http.port());

            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/healthz")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
            assertThat(client.send(HttpRequest.newBuilder(base.resolve("/readyz")).GET().build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);

            HttpResponse<String> rejectedResp = client.send(
                    HttpRequest.newBuilder(base.resolve("/api/runs"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"runId\":\"http-too-big\",\"workers\":12}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(rejectedResp.statusCode()).isEqualTo(400);
            assertThat(rejectedResp.body()).contains("REJECTED");

            workers.add(startWorker("http-w0", grpc.port(), store, 500L));
            workers.add(startWorker("http-w1", grpc.port(), store, 500L));

            HttpResponse<String> submitResp = client.send(
                    HttpRequest.newBuilder(base.resolve("/api/runs"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(
                                    "{\"runId\":\"http-ok\",\"workers\":2,\"seed\":55,\"hostCount\":2,\"vmCount\":4,\"cloudletCount\":30,\"checkpointIntervalWindows\":2}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(submitResp.statusCode()).isEqualTo(202);

            String runBody = "";
            long deadline = System.currentTimeMillis() + 15_000L;
            while (System.currentTimeMillis() < deadline) {
                HttpResponse<String> poll = client.send(
                        HttpRequest.newBuilder(base.resolve("/api/runs/http-ok")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                runBody = poll.body();
                if (runBody.contains("\"status\":\"COMPLETED\"")) {
                    break;
                }
                Thread.sleep(25L);
            }
            assertThat(runBody).contains("\"status\":\"COMPLETED\"");
            assertThat(runBody).contains("\"completedCloudlets\":30");
            assertThat(runBody).contains("\"signature\":");

            HttpResponse<String> demandResp = client.send(
                    HttpRequest.newBuilder(base.resolve("/api/keda/demand")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(demandResp.statusCode()).isEqualTo(200);
            assertThat(demandResp.body()).contains("\"demand\":0");

            HttpResponse<String> metricsResp = client.send(
                    HttpRequest.newBuilder(base.resolve("/metrics")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(metricsResp.statusCode()).isEqualTo(200);
            assertThat(metricsResp.body()).contains("sim_workers_demand 0");
            assertThat(metricsResp.body()).contains("sim_runs_completed_total 1");
            assertThat(metricsResp.body()).contains("sim_runs_rejected_total 1");
            assertThat(metricsResp.body()).contains("sim_events_per_window");
            assertThat(metricsResp.body()).contains("sim_barrier_wait_seconds_bucket{le=\"+Inf\"}");
            assertThat(metricsResp.body()).contains("sim_checkpoint_duration_seconds_bucket{le=\"+Inf\"}");
            assertThat(metricsResp.body()).doesNotContain("run_id=");
            assertThat(metricsResp.body()).doesNotContain("http-ok");
        } finally {
            closeAll(workers);
        }
    }

    @Test
    void exhaustingMaxRecoveryAttemptsMarksRunFailedAndRestoresDemandToZero() throws Exception {
        FileCheckpointStore store = new FileCheckpointStore(tempDir);
        WorkloadSpec spec = new WorkloadSpec(
                2,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                4,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                120,
                0L,
                25_000L,
                400L,
                3500L,
                1
        );
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(88L, spec);
        RunRequest req = new RunRequest(
                "exhaust-recovery-run",
                new RunConfig(88L, 2, 10_000L, false),
                scenario,
                VmAllocationPolicyType.FIRST_FIT,
                CloudletSchedulerType.FIRST_FIT,
                5_000L,
                1L,
                1 // only 1 recovery attempt allowed
        );

        List<WorkerGrpcClient> workers = new ArrayList<>();
        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), store, 4, 10_000L)) {
            server.start();
            WorkerGrpcClient w0 = startWorker("ex-w0", server.port(), store, 500L);
            WorkerGrpcClient w1 = startWorker("ex-w1", server.port(), store, 500L);
            workers.add(w0);
            workers.add(w1);

            CompletableFuture<SimulationStats> future = server.submitRun(req);
            long deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline
                    && store.findLatestCommittedMarker(req.runId()).isEmpty()
                    && !future.isDone()) {
                Thread.sleep(5L);
            }
            // Crash #1 (consumes retry 1 of 1)
            w1.close();
            Thread.sleep(50L);

            // Replacement joins and immediately crashes upon receiving RestorePartition -> exhausts maxRecoveryAttempts=1
            ManagedChannel badChannel = ManagedChannelBuilder.forAddress("localhost", server.port())
                    .usePlaintext()
                    .build();
            try {
                AtomicReference<StreamObserver<WorkerMessage>> outRef = new AtomicReference<>();
                outRef.set(SimulationCoordinatorServiceGrpc.newStub(badChannel)
                        .runSimulation(new StreamObserver<>() {
                            @Override
                            public void onNext(CoordinatorMessage value) {
                                if (value.hasRestorePartition() || value.hasWindowStart()) {
                                    StreamObserver<WorkerMessage> obs = outRef.get();
                                    if (obs != null) {
                                        obs.onCompleted();
                                    }
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                            }

                            @Override
                            public void onCompleted() {
                            }
                        }));
                outRef.get().onNext(WorkerMessage.newBuilder()
                        .setRegisterWorker(RegisterWorker.newBuilder()
                                .setWorkerPodId("crashing-replacement")
                                .setStatus(WorkerStatusProto.WORKER_STATUS_IDLE)
                                .build())
                        .build());

                assertThatThrownBy(() -> future.get(15, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class);
                RunRecord rec = server.service().findRun(req.runId()).orElseThrow();
                assertThat(rec.status()).isEqualTo(RunStatus.FAILED);
                assertThat(rec.recoveryAttempts()).isEqualTo(1);
                assertThat(server.service().workersDemand()).isZero();
            } finally {
                badChannel.shutdownNow();
            }
        } finally {
            closeAll(workers);
        }
    }

    private static WorkloadSpec smallWorkload() {
        return new WorkloadSpec(
                2,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                4,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                20,
                0L,
                15_000L,
                400L,
                1500L,
                1
        );
    }

    private static WorkerGrpcClient startWorker(
            String podId, int port, FileCheckpointStore store, long heartbeatMs) {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", port)
                .usePlaintext()
                .build();
        WorkerGrpcClient client = new WorkerGrpcClient(
                podId, channel, true, store, heartbeatMs, null);
        client.start();
        return client;
    }

    private static void closeAll(List<WorkerGrpcClient> workers) {
        for (WorkerGrpcClient w : workers) {
            try {
                w.close();
            } catch (Exception ignored) {
                // ignore teardown errors
            }
        }
    }
}
