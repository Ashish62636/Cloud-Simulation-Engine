package com.cloudsim.worker;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Lightweight HTTP endpoint for Kubernetes liveness ({@code /healthz}), readiness
 * ({@code /readyz}), preStop graceful drain ({@code /drain}), and Prometheus ({@code /metrics}).
 */
public final class WorkerHttpEndpoint implements AutoCloseable {

    private final HttpServer server;
    private final BooleanSupplier readinessCheck;
    private final Runnable drainAction;
    private final Supplier<String> metricsSupplier;
    private final AtomicBoolean draining = new AtomicBoolean(false);

    public WorkerHttpEndpoint(int port, BooleanSupplier readinessCheck, Runnable drainAction)
            throws IOException {
        this(port, readinessCheck, drainAction, () -> "");
    }

    public WorkerHttpEndpoint(
            int port,
            BooleanSupplier readinessCheck,
            Runnable drainAction,
            Supplier<String> metricsSupplier)
            throws IOException {
        this.readinessCheck = Objects.requireNonNull(readinessCheck, "readinessCheck must not be null");
        this.drainAction = Objects.requireNonNull(drainAction, "drainAction must not be null");
        this.metricsSupplier = Objects.requireNonNull(metricsSupplier, "metricsSupplier must not be null");
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        this.server.setExecutor(Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "worker-http");
            t.setDaemon(true);
            return t;
        }));
        this.server.createContext("/healthz", this::handleHealthz);
        this.server.createContext("/readyz", this::handleReadyz);
        this.server.createContext("/drain", this::handleDrain);
        this.server.createContext("/metrics", this::handleMetrics);
    }

    public void start() {
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    public boolean isDraining() {
        return draining.get();
    }

    private void handleHealthz(HttpExchange ex) throws IOException {
        writeJson(ex, 200, "{\"status\":\"ok\"}");
    }

    private void handleReadyz(HttpExchange ex) throws IOException {
        boolean ready = !draining.get() && readinessCheck.getAsBoolean();
        writeJson(ex, ready ? 200 : 503, ready ? "{\"status\":\"ready\"}" : "{\"status\":\"not_ready\"}");
    }

    private void handleDrain(HttpExchange ex) throws IOException {
        draining.set(true);
        drainAction.run();
        writeJson(ex, 200, "{\"status\":\"drained\"}");
    }

    private void handleMetrics(HttpExchange ex) throws IOException {
        byte[] bytes = metricsSupplier.get().getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
        ex.sendResponseHeaders(200, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static void writeJson(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
