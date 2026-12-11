package com.cloudsim.coordinator;

import com.cloudsim.core.RunConfig;
import com.cloudsim.core.SimulationSignature;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Lightweight HTTP API for Kubernetes health probes, KEDA external metrics scaler
 * ({@code /api/keda/demand}), Prometheus scraping ({@code /metrics}), and run submission/status
 * ({@code POST /api/runs}, {@code GET /api/runs/{id}}).
 */
public final class CoordinatorHttpServer implements AutoCloseable {

    private static final Pattern JSON_KV_PATTERN = Pattern.compile(
            "\"([A-Za-z0-9_]+)\"\\s*:\\s*(?:\"([^\"]*)\"|(-?\\d+(?:\\.\\d+)?)|true|false)");

    private final HttpServer server;
    private final CoordinatorGrpcService service;
    private volatile boolean started;

    public CoordinatorHttpServer(int port, CoordinatorGrpcService service) throws IOException {
        this.service = Objects.requireNonNull(service, "service must not be null");
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        this.server.setExecutor(Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "coordinator-http");
            t.setDaemon(true);
            return t;
        }));
        this.server.createContext("/healthz", this::handleHealthz);
        this.server.createContext("/readyz", this::handleReadyz);
        this.server.createContext("/api/keda/demand", this::handleKedaDemand);
        this.server.createContext("/metrics", this::handleMetrics);
        this.server.createContext("/api/runs", this::handleRuns);
    }

    public void start() {
        server.start();
        this.started = true;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handleHealthz(HttpExchange ex) throws IOException {
        writeResponse(ex, 200, "application/json", "{\"status\":\"ok\"}");
    }

    private void handleReadyz(HttpExchange ex) throws IOException {
        if (started) {
            writeResponse(ex, 200, "application/json", "{\"status\":\"ready\"}");
        } else {
            writeResponse(ex, 503, "application/json", "{\"status\":\"starting\"}");
        }
    }

    private void handleKedaDemand(HttpExchange ex) throws IOException {
        CoordinatorGrpcService.MetricsSnapshot snap = service.metricsSnapshot();
        String json = String.format(
                Locale.ROOT,
                "{\"demand\":%d,\"pendingRuns\":%d,\"recoveringRuns\":%d,\"workersBusy\":%d,\"workersIdle\":%d}",
                snap.workersDemand(),
                snap.pendingRuns(),
                snap.recoveringRuns(),
                snap.workersBusy(),
                snap.workersIdle());
        writeResponse(ex, 200, "application/json", json);
    }

    private void handleMetrics(HttpExchange ex) throws IOException {
        CoordinatorGrpcService.MetricsSnapshot m = service.metricsSnapshot();
        StringBuilder sb = new StringBuilder(512);
        appendGauge(sb, "sim_workers_demand", "Total worker pods demanded (busy + pending + recovering)", m.workersDemand());
        appendGauge(sb, "sim_workers_connected", "Total connected worker pods", m.workersConnected());
        appendGauge(sb, "sim_workers_idle", "Connected idle worker pods", m.workersIdle());
        appendGauge(sb, "sim_workers_busy", "Connected busy worker pods", m.workersBusy());
        appendGauge(sb, "sim_runs_pending", "Pending simulation runs in queue", m.pendingRuns());
        appendGauge(sb, "sim_runs_recovering", "Simulation runs currently recovering", m.recoveringRuns());
        appendCounter(sb, "sim_runs_completed_total", "Completed simulation runs", m.completedRunsTotal());
        appendCounter(sb, "sim_runs_failed_total", "Failed simulation runs", m.failedRunsTotal());
        appendCounter(sb, "sim_runs_rejected_total", "Rejected simulation runs", m.rejectedRunsTotal());
        appendCounter(sb, "sim_recovery_attempts_total", "Total worker crash recovery attempts", m.recoveryAttemptsTotal());
        appendCounter(sb, "sim_windows_completed_total", "Total time windows completed across runs", m.windowsCompletedTotal());
        appendGauge(sb, "sim_events_per_window", "Average simulation events executed per barrier window", m.eventsPerWindowAvg());
        writeResponse(ex, 200, "text/plain; version=0.0.4; charset=utf-8", sb.toString());
    }

    private void handleRuns(HttpExchange ex) throws IOException {
        String method = ex.getRequestMethod();
        String path = ex.getRequestURI().getPath();
        if ("POST".equalsIgnoreCase(method) && "/api/runs".equals(path)) {
            handleSubmitRun(ex);
            return;
        }
        if ("GET".equalsIgnoreCase(method) && path.startsWith("/api/runs/")) {
            String runId = path.substring("/api/runs/".length());
            if (runId.isBlank() || runId.contains("/")) {
                writeResponse(ex, 400, "application/json", "{\"error\":\"Invalid runId\"}");
                return;
            }
            handleGetRun(ex, runId);
            return;
        }
        writeResponse(ex, 404, "application/json", "{\"error\":\"Not found\"}");
    }

    private void handleSubmitRun(HttpExchange ex) throws IOException {
        String body;
        try (InputStream in = ex.getRequestBody()) {
            body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        Map<String, String> fields = parseFlatJson(body);
        String runId = fields.getOrDefault("runId", "run-" + UUID.randomUUID().toString().substring(0, 8));
        int workers = parseInt(fields.get("workers"), 1);
        long seed = parseLong(fields.get("seed"), 42L);
        int hostCount = parseInt(fields.get("hostCount"), 4);
        int vmCount = parseInt(fields.get("vmCount"), 8);
        int cloudletCount = parseInt(fields.get("cloudletCount"), 100);
        long latencyUs = parseLong(fields.get("latencyUs"), 10_000L);
        long windowTimeoutMs = parseLong(fields.get("windowTimeoutMs"), RunRequest.DEFAULT_WINDOW_TIMEOUT_MS);
        long checkpointInterval = parseLong(fields.get("checkpointIntervalWindows"), 5L);
        int maxRecovery = parseInt(fields.get("maxRecoveryAttempts"), RunRequest.DEFAULT_MAX_RECOVERY_ATTEMPTS);
        VmAllocationPolicyType vmPolicy = VmAllocationPolicyType.valueOf(
                fields.getOrDefault("vmPolicy", VmAllocationPolicyType.BEST_FIT.name()));
        CloudletSchedulerType scheduler = CloudletSchedulerType.valueOf(
                fields.getOrDefault("cloudletScheduler", CloudletSchedulerType.ROUND_ROBIN.name()));

        RunConfig config = RunConfig.of(seed, workers, latencyUs);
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
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(seed, workload);
        RunRequest request = new RunRequest(
                runId,
                config,
                scenario,
                vmPolicy,
                scheduler,
                windowTimeoutMs,
                checkpointInterval,
                maxRecovery
        );

        CompletableFuture<SimulationStats> fut = service.submitRun(request);
        if (fut.isCompletedExceptionally()) {
            String errMsg = extractErrorMessage(fut);
            writeResponse(ex, 400, "application/json",
                    "{\"runId\":\"" + escapeJson(runId) + "\",\"status\":\"REJECTED\",\"error\":\""
                            + escapeJson(errMsg) + "\"}");
            return;
        }
        writeResponse(ex, 202, "application/json",
                "{\"runId\":\"" + escapeJson(runId) + "\",\"status\":\"PENDING\",\"workers\":" + workers + "}");
    }

    private void handleGetRun(HttpExchange ex, String runId) throws IOException {
        Optional<RunRecord> opt = service.findRun(runId);
        if (opt.isEmpty()) {
            writeResponse(ex, 404, "application/json", "{\"error\":\"Run not found\"}");
            return;
        }
        RunRecord r = opt.get();
        StringBuilder json = new StringBuilder(256);
        json.append('{');
        json.append("\"runId\":\"").append(escapeJson(r.request().runId())).append("\",");
        json.append("\"status\":\"").append(r.status().name()).append("\",");
        json.append("\"workers\":").append(r.request().config().workerCount()).append(',');
        json.append("\"recoveryAttempts\":").append(r.recoveryAttempts());
        if (r.errorMessage() != null && !r.errorMessage().isBlank()) {
            json.append(",\"error\":\"").append(escapeJson(r.errorMessage())).append('"');
        }
        SimulationStats stats = r.result();
        if (stats != null) {
            SimulationSignature sig = stats.signature();
            json.append(",\"makespanUs\":").append(stats.makespanUs());
            json.append(",\"totalEventsProcessed\":").append(stats.totalEventsProcessed());
            json.append(",\"placedVms\":").append(stats.placedVms());
            json.append(",\"rejectedVms\":").append(stats.rejectedVms());
            json.append(",\"completedCloudlets\":").append(stats.completedCloudlets());
            json.append(",\"signature\":\"").append(sig.eventCount())
                    .append(':').append(sig.eventHashXor())
                    .append(':').append(sig.eventHashSum())
                    .append(':').append(sig.stateHashXor())
                    .append(':').append(sig.stateHashSum())
                    .append('"');
        }
        json.append('}');
        writeResponse(ex, 200, "application/json", json.toString());
    }

    private static void appendGauge(StringBuilder sb, String name, String help, double val) {
        sb.append("# HELP ").append(name).append(' ').append(help).append('\n');
        sb.append("# TYPE ").append(name).append(" gauge\n");
        sb.append(name).append(' ').append(String.format(Locale.ROOT, "%.4f", val)).append('\n');
    }

    private static void appendGauge(StringBuilder sb, String name, String help, long val) {
        sb.append("# HELP ").append(name).append(' ').append(help).append('\n');
        sb.append("# TYPE ").append(name).append(" gauge\n");
        sb.append(name).append(' ').append(val).append('\n');
    }

    private static void appendCounter(StringBuilder sb, String name, String help, long val) {
        sb.append("# HELP ").append(name).append(' ').append(help).append('\n');
        sb.append("# TYPE ").append(name).append(" counter\n");
        sb.append(name).append(' ').append(val).append('\n');
    }

    private static Map<String, String> parseFlatJson(String body) {
        Map<String, String> map = new LinkedHashMap<>();
        if (body == null || body.isBlank()) {
            return map;
        }
        Matcher m = JSON_KV_PATTERN.matcher(body);
        while (m.find()) {
            String key = m.group(1);
            String val = m.group(2) != null ? m.group(2) : m.group(3);
            if (val != null) {
                map.put(key, val);
            }
        }
        return map;
    }

    private static int parseInt(String val, int fallback) {
        if (val == null || val.isBlank()) {
            return fallback;
        }
        return Integer.parseInt(val);
    }

    private static long parseLong(String val, long fallback) {
        if (val == null || val.isBlank()) {
            return fallback;
        }
        return Long.parseLong(val);
    }

    private static String extractErrorMessage(CompletableFuture<?> fut) {
        try {
            fut.get();
            return "";
        } catch (ExecutionException ex) {
            return ex.getCause() == null ? ex.getMessage() : ex.getCause().getMessage();
        } catch (Exception ex) {
            return ex.getMessage();
        }
    }

    private static String escapeJson(String s) {
        if (s == null) {
            return "";
        }
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static void writeResponse(HttpExchange ex, int status, String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", contentType);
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
