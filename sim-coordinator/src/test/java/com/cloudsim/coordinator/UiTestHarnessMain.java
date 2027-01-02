package com.cloudsim.coordinator;

import com.cloudsim.checkpoint.FileCheckpointStore;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import com.cloudsim.worker.WorkerGrpcClient;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Lightweight local HTTP + gRPC Coordinator harness with 4 in-process workers for Playwright
 * UI end-to-end verification (no Docker or Kubernetes required).
 */
public final class UiTestHarnessMain {

    private UiTestHarnessMain() {
    }

    public static void main(String[] args) throws Exception {
        int httpPort = args.length > 0 ? Integer.parseInt(args[0]) : 8080;
        int grpcPort = args.length > 1 ? Integer.parseInt(args[1]) : 9090;
        int workerCount = args.length > 2 ? Integer.parseInt(args[2]) : 4;

        Path ckptDir = Files.createTempDirectory("cloudsim-ui-harness-");
        FileCheckpointStore store = new FileCheckpointStore(ckptDir);
        CoordinatorGrpcServer grpc = new CoordinatorGrpcServer(
                grpcPort, new InMemoryRunQueueStore(), store, 8, 15_000L);
        CoordinatorHttpServer http = new CoordinatorHttpServer(httpPort, grpc.service());
        grpc.start();
        http.start();

        List<WorkerGrpcClient> workers = new ArrayList<>();
        for (int i = 0; i < workerCount; i++) {
            ManagedChannel ch = ManagedChannelBuilder.forAddress("127.0.0.1", grpc.port())
                    .usePlaintext()
                    .build();
            WorkerGrpcClient w = new WorkerGrpcClient("sim-worker-local-" + i, ch, true, store, 500L, null);
            w.start();
            workers.add(w);
        }

        // Seed one completed baseline run and one rejected run so the UI starts with real coordinator records
        long seed = 9001L;
        WorkloadSpec smoke = new WorkloadSpec(
                4,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                8,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                60,
                0L,
                20_000L,
                400L,
                3500L,
                1
        );
        RunRequest seeded = new RunRequest(
                "seed-baseline-n2",
                RunConfig.of(seed, 2, 25_000L),
                ScenarioSpec.fromWorkload(seed, smoke),
                VmAllocationPolicyType.BEST_FIT,
                CloudletSchedulerType.ROUND_ROBIN,
                10_000L,
                2L,
                3
        );
        grpc.service().submitRun(seeded).get(30, TimeUnit.SECONDS);

        WorkloadSpec tooLarge = new WorkloadSpec(
                4,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                8,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                100,
                0L,
                20_000L,
                400L,
                3500L,
                1
        );
        grpc.service().submitRun(new RunRequest(
                "k8s-reject-99",
                RunConfig.of(seed, 99, 10_000L),
                ScenarioSpec.fromWorkload(seed, tooLarge),
                VmAllocationPolicyType.BEST_FIT,
                CloudletSchedulerType.ROUND_ROBIN,
                10_000L,
                25L,
                3
        ));

        System.out.println("UI_HARNESS_READY http=" + http.port() + " grpc=" + grpc.port());
        System.out.flush();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (WorkerGrpcClient w : workers) {
                try {
                    w.close();
                } catch (Exception ignored) {
                }
            }
            http.close();
            try {
                grpc.close();
            } catch (Exception ignored) {
            }
        }));
        Thread.currentThread().join();
    }
}
