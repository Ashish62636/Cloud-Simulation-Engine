package com.cloudsim.coordinator;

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
        this.service = new CoordinatorGrpcService();
        this.server = ServerBuilder.forPort(port)
                .addService(service)
                .build();
    }

    public void start() throws IOException {
        server.start();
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
