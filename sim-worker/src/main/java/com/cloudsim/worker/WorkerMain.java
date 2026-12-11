package com.cloudsim.worker;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.net.InetAddress;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Container entrypoint for a pooled {@code sim-worker} process.
 */
public final class WorkerMain {

    private static final Logger LOG = Logger.getLogger(WorkerMain.class.getName());

    private WorkerMain() {
    }

    public static void main(String[] args) throws Exception {
        String host = envOrDefault("COORDINATOR_HOST", "localhost");
        int port = Integer.parseInt(envOrDefault("COORDINATOR_PORT", "9090"));
        String podId = envOrDefault("WORKER_POD_ID", defaultWorkerId());

        LOG.info("Starting sim-worker podId=" + podId + " targeting " + host + ":" + port);

        ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();

        try (WorkerGrpcClient client = new WorkerGrpcClient(podId, channel, true)) {
            Runtime.getRuntime().addShutdownHook(new Thread(client::close));
            connectWithBackoff(client);
            while (!client.awaitCompletion(1, TimeUnit.SECONDS)) {
                // Keep waiting until stream completes or process terminates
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
