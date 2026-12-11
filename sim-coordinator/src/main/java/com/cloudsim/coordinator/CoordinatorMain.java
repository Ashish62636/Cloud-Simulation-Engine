package com.cloudsim.coordinator;

import com.cloudsim.checkpoint.CheckpointStore;
import com.cloudsim.checkpoint.FileCheckpointStore;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Container entrypoint for the long-lived {@code sim-coordinator} gRPC + HTTP service.
 */
public final class CoordinatorMain {

    private static final Logger LOG = Logger.getLogger(CoordinatorMain.class.getName());

    private CoordinatorMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(envOrDefault("COORDINATOR_PORT", "9090"));
        int httpPort = Integer.parseInt(envOrDefault("HTTP_PORT", "8080"));
        String redisHost = System.getenv("REDIS_HOST");
        int redisPort = Integer.parseInt(envOrDefault("REDIS_PORT", "6379"));
        String checkpointDir = System.getenv("CHECKPOINT_DIR");
        int maxWorkerReplicas = Integer.parseInt(envOrDefault(
                "MAX_WORKER_REPLICAS",
                Integer.toString(CoordinatorGrpcService.DEFAULT_MAX_WORKER_REPLICAS)));
        long heartbeatTimeoutMs = Long.parseLong(envOrDefault(
                "HEARTBEAT_TIMEOUT_MS",
                Long.toString(CoordinatorGrpcService.DEFAULT_HEARTBEAT_TIMEOUT_MS)));

        int runWorkers = Integer.parseInt(envOrDefault("RUN_WORKERS", "0"));
        long runSeed = Long.parseLong(envOrDefault("RUN_SEED", "42"));
        int hostCount = Integer.parseInt(envOrDefault("RUN_HOST_COUNT", "6"));
        int vmCount = Integer.parseInt(envOrDefault("RUN_VM_COUNT", "12"));
        int cloudletCount = Integer.parseInt(envOrDefault("RUN_CLOUDLET_COUNT", "500"));
        long latencyTicks = Long.parseLong(envOrDefault("RUN_LATENCY_US", "10000"));
        long checkpointInterval = Long.parseLong(envOrDefault("RUN_CHECKPOINT_INTERVAL", "5"));
        int maxRecoveryAttempts = Integer.parseInt(envOrDefault("RUN_MAX_RECOVERY_ATTEMPTS", "3"));
        boolean exitAfterRun = Boolean.parseBoolean(envOrDefault("EXIT_AFTER_RUN", "true"));

        RunQueueStore queueStore = (redisHost != null && !redisHost.isBlank())
                ? new RedisRunQueueStore(redisHost, redisPort)
                : new InMemoryRunQueueStore();
        CheckpointStore checkpointStore = (checkpointDir != null && !checkpointDir.isBlank())
                ? new FileCheckpointStore(Path.of(checkpointDir))
                : null;

        LOG.info("Starting sim-coordinator gRPC=" + port
                + " http=" + httpPort
                + " maxWorkerReplicas=" + maxWorkerReplicas
                + " queue=" + (redisHost != null && !redisHost.isBlank() ? "redis:" + redisHost + ":" + redisPort : "in-memory")
                + " checkpoints=" + (checkpointStore != null ? checkpointDir : "disabled"));

        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(
                port, queueStore, checkpointStore, maxWorkerReplicas, heartbeatTimeoutMs);
             CoordinatorHttpServer httpServer = new CoordinatorHttpServer(httpPort, server.service())) {
            server.start();
            httpServer.start();
            LOG.info("sim-coordinator listening on gRPC:" + server.port() + " HTTP:" + httpServer.port());

            if (runWorkers > 0) {
                RunConfig config = RunConfig.of(runSeed, runWorkers, latencyTicks);
                WorkloadSpec workload = new WorkloadSpec(
                        hostCount,
                        new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                        vmCount,
                        new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                        cloudletCount,
                        0L,
                        20_000L,
                        400L,
                        3500L,
                        1
                );
                ScenarioSpec scenario = ScenarioSpec.fromWorkload(runSeed, workload);
                RunRequest request = RunRequest.of(
                        "run-" + runSeed + "-n" + runWorkers,
                        config,
                        scenario,
                        VmAllocationPolicyType.BEST_FIT,
                        CloudletSchedulerType.ROUND_ROBIN,
                        checkpointInterval,
                        maxRecoveryAttempts
                );
                long startNs = System.nanoTime();
                SimulationStats stats = server.submitRun(request).get(5, TimeUnit.MINUTES);
                long wallMs = (System.nanoTime() - startNs) / 1_000_000L;
                System.out.printf(
                        "COORDINATOR_RUN_COMPLETE runId=%s workers=%d wallMs=%d events=%d completed=%d makespanUs=%d sig=%s%n",
                        request.runId(),
                        runWorkers,
                        wallMs,
                        stats.totalEventsProcessed(),
                        stats.completedCloudlets(),
                        stats.makespanUs(),
                        stats.signature());

                if (exitAfterRun) {
                    return;
                }
            }

            Thread.currentThread().join();
        }
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? fallback : val;
    }
}
