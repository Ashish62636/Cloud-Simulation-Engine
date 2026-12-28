package com.cloudsim.coordinator;

import com.cloudsim.checkpoint.CheckpointStore;
import com.cloudsim.core.engine.SimulationStats;
import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Embedded gRPC server lifecycle wrapper for {@link CoordinatorGrpcService}.
 */
public final class CoordinatorGrpcServer implements AutoCloseable {

    private final CoordinatorGrpcService service;
    private final Server server;

    public CoordinatorGrpcServer(int port) {
        this(port, new InMemoryRunQueueStore(), null,
                CoordinatorGrpcService.DEFAULT_MAX_WORKER_REPLICAS,
                CoordinatorGrpcService.DEFAULT_HEARTBEAT_TIMEOUT_MS);
    }

    public CoordinatorGrpcServer(
            int port,
            RunQueueStore queueStore,
            CheckpointStore checkpointStore,
            int maxWorkerReplicas,
            long heartbeatTimeoutMs) {
        this.service = new CoordinatorGrpcService(
                queueStore, checkpointStore, maxWorkerReplicas, heartbeatTimeoutMs);
        this.server = ServerBuilder.forPort(port)
                .maxInboundMessageSize(64 * 1024 * 1024)
                .addService(service)
                .build();
    }

    public void start() throws IOException {
        server.start();
        service.resumeIncompleteRuns();
    }

    public int port() {
        return server.getPort();
    }

    public CoordinatorGrpcService service() {
        return service;
    }

    public CompletableFuture<SimulationStats> submitRun(RunRequest request) {
        return service.submitRun(request);
    }

    @Override
    public void close() {
        service.close();
        server.shutdown();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            server.shutdownNow();
        }
    }
}
