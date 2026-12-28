package com.cloudsim.worker;

import com.cloudsim.checkpoint.CheckpointStore;
import com.cloudsim.checkpoint.FileCheckpointStore;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.net.InetAddress;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

/**
 * Container entrypoint for a pooled {@code sim-worker} process with checkpoint storage,
 * heartbeat emission, pod-deletion-cost annotation updates, and HTTP health/drain endpoints.
 */
public final class WorkerMain {

    private static final Logger LOG = Logger.getLogger(WorkerMain.class.getName());

    private WorkerMain() {
    }

    public static void main(String[] args) throws Exception {
        String host = envOrDefault("COORDINATOR_HOST", "localhost");
        int port = Integer.parseInt(envOrDefault("COORDINATOR_PORT", "9090"));
        String podId = envOrDefault("WORKER_POD_ID", envOrDefault("POD_NAME", defaultWorkerId()));
        String podName = envOrDefault("POD_NAME", podId);
        String namespace = envOrDefault("POD_NAMESPACE", "");
        int httpPort = Integer.parseInt(envOrDefault("WORKER_HTTP_PORT", "8081"));
        long heartbeatMs = Long.parseLong(envOrDefault("HEARTBEAT_INTERVAL_MS", "2000"));
        long drainTimeoutSec = Long.parseLong(envOrDefault("DRAIN_TIMEOUT_SECONDS", "55"));
        String checkpointDir = System.getenv("CHECKPOINT_DIR");

        CheckpointStore checkpointStore = (checkpointDir != null && !checkpointDir.isBlank())
                ? new FileCheckpointStore(Path.of(checkpointDir))
                : null;

        LOG.info("Starting sim-worker podId=" + podId
                + " targeting " + host + ":" + port
                + (checkpointStore != null ? " checkpoints=" + checkpointDir : ""));

        AtomicBoolean draining = new AtomicBoolean(false);
        AtomicReference<WorkerGrpcClient> activeClient = new AtomicReference<>();
        WorkerMetrics metrics = new WorkerMetrics();

        try (PodDeletionCostUpdater deletionCost = new PodDeletionCostUpdater(podName, namespace);
             WorkerHttpEndpoint http = new WorkerHttpEndpoint(
                     httpPort,
                     () -> {
                         WorkerGrpcClient c = activeClient.get();
                         return c != null && c.isReady();
                     },
                     () -> {
                         draining.set(true);
                         deletionCost.setBusy(false);
                         WorkerGrpcClient c = activeClient.get();
                         if (c != null) {
                             c.drainGracefully(drainTimeoutSec, TimeUnit.SECONDS);
                         }
                     },
                     metrics::scrape)) {
            deletionCost.setBusy(false);
            http.start();

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                draining.set(true);
                WorkerGrpcClient c = activeClient.get();
                if (c != null) {
                    c.drainGracefully(5, TimeUnit.SECONDS);
                    c.close();
                }
            }));

            while (!draining.get()) {
                ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                        .maxInboundMessageSize(64 * 1024 * 1024)
                        .usePlaintext()
                        .build();
                try (WorkerGrpcClient client = new WorkerGrpcClient(
                        podId,
                        channel,
                        true,
                        checkpointStore,
                        heartbeatMs,
                        deletionCost::setBusy,
                        metrics)) {
                    activeClient.set(client);
                    connectWithBackoff(client);
                    while (!draining.get() && !client.awaitCompletion(1, TimeUnit.SECONDS)) {
                        // Keep waiting while connected to coordinator
                    }
                } catch (Exception ex) {
                    if (!draining.get()) {
                        LOG.warning("Disconnected from coordinator (" + ex.getMessage() + "); retrying");
                    }
                } finally {
                    deletionCost.setBusy(false);
                    activeClient.set(null);
                }
                if (!draining.get()) {
                    Thread.sleep(1_000L);
                }
            }
        }
    }

    private static void connectWithBackoff(WorkerGrpcClient client) throws InterruptedException {
        int maxAttempts = 30;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                client.start();
                return;
            } catch (RuntimeException ex) {
                if (attempt == maxAttempts) {
                    throw ex;
                }
                Thread.sleep(1000L);
            }
        }
    }

    private static String defaultWorkerId() {
        try {
            return InetAddress.getLocalHost().getHostName() + "-" + UUID.randomUUID().toString().substring(0, 6);
        } catch (Exception ex) {
            return "worker-" + UUID.randomUUID().toString().substring(0, 8);
        }
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? fallback : val;
    }
}
