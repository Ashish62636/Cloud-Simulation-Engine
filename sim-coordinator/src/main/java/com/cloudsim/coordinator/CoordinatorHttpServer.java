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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Lightweight HTTP API for Kubernetes health probes, KEDA external metrics scaler
 * ({@code /api/keda/demand}), Prometheus scraping ({@code /metrics}), cluster state
 * ({@code /api/cluster}), run management ({@code /api/runs}), and SSE progress streaming
 * ({@code /api/runs/{id}/events}).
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
        this.server.createContext("/api/cluster", this::handleCluster);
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
        if (handleCorsPreflight(ex)) {
            return;
        }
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

    private void handleCluster(HttpExchange ex) throws IOException {
        if (handleCorsPreflight(ex)) {
            return;
        }
        CoordinatorGrpcService.ClusterSnapshot cs = service.clusterSnapshot();
        CoordinatorGrpcService.MetricsSnapshot m = cs.metrics();
        StringBuilder sb = new StringBuilder(512);
        sb.append('{');
        sb.append("\"maxWorkerReplicas\":").append(cs.maxWorkerReplicas()).append(',');
        sb.append("\"workersConnected\":").append(m.workersConnected()).append(',');
        sb.append("\"workersIdle\":").append(m.workersIdle()).append(',');
        sb.append("\"workersBusy\":").append(m.workersBusy()).append(',');
        sb.append("\"workersDemand\":").append(m.workersDemand()).append(',');
        sb.append("\"pendingRuns\":").append(m.pendingRuns()).append(',');
        sb.append("\"recoveringRuns\":").append(m.recoveringRuns()).append(',');
        sb.append("\"completedRunsTotal\":").append(m.completedRunsTotal()).append(',');
        sb.append("\"failedRunsTotal\":").append(m.failedRunsTotal()).append(',');
        sb.append("\"rejectedRunsTotal\":").append(m.rejectedRunsTotal()).append(',');
        sb.append("\"recoveryAttemptsTotal\":").append(m.recoveryAttemptsTotal()).append(',');
        sb.append("\"windowsCompletedTotal\":").append(m.windowsCompletedTotal()).append(',');
        sb.append(String.format(Locale.ROOT, "\"eventsPerWindowAvg\":%.2f,", m.eventsPerWindowAvg()));
        sb.append("\"workers\":[");
        List<CoordinatorGrpcService.WorkerSlotView> workers = cs.workers();
        for (int i = 0; i < workers.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            CoordinatorGrpcService.WorkerSlotView w = workers.get(i);
            sb.append('{')
                    .append("\"podId\":\"").append(escapeJson(w.podId())).append("\",")
                    .append("\"state\":\"").append(escapeJson(w.state())).append("\",")
                    .append("\"runId\":\"").append(escapeJson(w.runId())).append("\",")
                    .append("\"partitionId\":").append(w.partitionId()).append(',')
                    .append("\"role\":\"").append(escapeJson(w.role())).append("\",")
                    .append("\"deletionCost\":").append(w.deletionCost()).append(',')
                    .append("\"lastHeartbeatMs\":").append(w.lastHeartbeatMs())
                    .append('}');
        }
        sb.append("]}");
        writeResponse(ex, 200, "application/json", sb.toString());
    }

    private void handleMetrics(HttpExchange ex) throws IOException {
        if (handleCorsPreflight(ex)) {
            return;
        }
        writeResponse(
                ex,
                200,
                "text/plain; version=0.0.4; charset=utf-8",
                service.scrapePrometheusMetrics());
    }

    private void handleRuns(HttpExchange ex) throws IOException {
        if (handleCorsPreflight(ex)) {
            return;
        }
        String method = ex.getRequestMethod();
        String path = ex.getRequestURI().getPath();
        if ("GET".equalsIgnoreCase(method) && "/api/runs".equals(path)) {
            handleListRuns(ex);
            return;
        }
        if ("POST".equalsIgnoreCase(method) && "/api/runs".equals(path)) {
            handleSubmitRun(ex);
            return;
        }
        if (path.startsWith("/api/runs/")) {
            String rest = path.substring("/api/runs/".length());
            if ("GET".equalsIgnoreCase(method) && rest.endsWith("/events")) {
                String runId = rest.substring(0, rest.length() - "/events".length());
                if (runId.isBlank() || runId.contains("/")) {
                    writeResponse(ex, 400, "application/json", "{\"error\":\"Invalid runId\"}");
                    return;
                }
                handleRunEventsSse(ex, runId);
                return;
            }
            if ("POST".equalsIgnoreCase(method) && rest.endsWith("/cancel")) {
                String runId = rest.substring(0, rest.length() - "/cancel".length());
                if (runId.isBlank() || runId.contains("/")) {
                    writeResponse(ex, 400, "application/json", "{\"error\":\"Invalid runId\"}");
                    return;
                }
                handleCancelRun(ex, runId);
                return;
            }
            if ("GET".equalsIgnoreCase(method) && !rest.isBlank() && !rest.contains("/")) {
                handleGetRun(ex, rest);
                return;
            }
            writeResponse(ex, 400, "application/json", "{\"error\":\"Invalid runId\"}");
            return;
        }
        writeResponse(ex, 404, "application/json", "{\"error\":\"Not found\"}");
    }

    private void handleListRuns(HttpExchange ex) throws IOException {
        List<RunRecord> runs = service.listAllRuns();
        StringBuilder sb = new StringBuilder(Math.max(128, runs.size() * 256));
        sb.append("{\"runs\":[");
        for (int i = 0; i < runs.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            appendRunRecordJson(sb, runs.get(i), service.latestRunProgress(runs.get(i).request().runId()).orElse(null));
        }
        sb.append("]}");
        writeResponse(ex, 200, "application/json", sb.toString());
    }

    private void handleCancelRun(HttpExchange ex, String runId) throws IOException {
        boolean cancelled = service.cancelRun(runId);
        if (!cancelled) {
            writeResponse(ex, 404, "application/json", "{\"error\":\"Active or pending run not found\"}");
            return;
        }
        writeResponse(ex, 200, "application/json",
                "{\"runId\":\"" + escapeJson(runId) + "\",\"status\":\"CANCELLED\"}");
    }

    private void handleRunEventsSse(HttpExchange ex, String runId) throws IOException {
        Optional<RunRecord> existing = service.findRun(runId);
        if (existing.isEmpty()) {
            writeResponse(ex, 404, "application/json", "{\"error\":\"Run not found\"}");
            return;
        }
        BlockingQueue<CoordinatorGrpcService.RunProgressEvent> queue = new LinkedBlockingQueue<>(64);
        AutoCloseable subscription = service.subscribeRunProgress(runId, ev -> {
            if (!queue.offer(ev)) {
                queue.poll();
                queue.offer(ev);
            }
        });

        addCorsHeaders(ex);
        ex.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
        ex.getResponseHeaders().set("Cache-Control", "no-cache");
        ex.getResponseHeaders().set("Connection", "keep-alive");
        ex.sendResponseHeaders(200, 0);

        try (OutputStream out = ex.getResponseBody(); AutoCloseable ignoredSub = subscription) {
            CoordinatorGrpcService.RunProgressEvent initial =
                    service.latestRunProgress(runId).orElseGet(() -> progressFromRecord(existing.get()));
            writeSseEvent(out, initial);
            if (isTerminalStatus(initial.status())) {
                return;
            }
            while (!Thread.currentThread().isInterrupted()) {
                CoordinatorGrpcService.RunProgressEvent ev = queue.poll(15, TimeUnit.SECONDS);
                if (ev == null) {
                    out.write(": keepalive\n\n".getBytes(StandardCharsets.UTF_8));
                    out.flush();
                    Optional<RunRecord> fresh = service.findRun(runId);
                    if (fresh.isPresent() && isTerminalStatus(fresh.get().status())) {
                        writeSseEvent(out, service.latestRunProgress(runId)
                                .orElseGet(() -> progressFromRecord(fresh.get())));
                        return;
                    }
                    continue;
                }
                writeSseEvent(out, ev);
                if (isTerminalStatus(ev.status())) {
                    return;
                }
            }
        } catch (InterruptedException exInt) {
            Thread.currentThread().interrupt();
        } catch (Exception ignored) {
            // Client closed stream
        }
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
        StringBuilder json = new StringBuilder(384);
        appendRunRecordJson(json, opt.get(), service.latestRunProgress(runId).orElse(null));
        writeResponse(ex, 200, "application/json", json.toString());
    }

    private static void appendRunRecordJson(
            StringBuilder json,
            RunRecord r,
            CoordinatorGrpcService.RunProgressEvent progress) {
        RunRequest req = r.request();
        json.append('{');
        json.append("\"runId\":\"").append(escapeJson(req.runId())).append("\",");
        json.append("\"status\":\"").append(r.status().name()).append("\",");
        json.append("\"workers\":").append(req.config().workerCount()).append(',');
        json.append("\"seed\":").append(req.config().runSeed()).append(',');
        json.append("\"hostCount\":").append(req.scenario().hosts().size()).append(',');
        json.append("\"vmCount\":").append(req.scenario().vms().size()).append(',');
        json.append("\"cloudletCount\":").append(req.scenario().cloudlets().size()).append(',');
        json.append("\"latencyUs\":").append(req.config().networkLatencyTicks()).append(',');
        json.append("\"checkpointIntervalWindows\":").append(req.checkpointIntervalWindows()).append(',');
        json.append("\"maxRecoveryAttempts\":").append(req.maxRecoveryAttempts()).append(',');
        json.append("\"vmPolicy\":\"").append(req.vmPolicy().name()).append("\",");
        json.append("\"cloudletScheduler\":\"").append(req.cloudletScheduler().name()).append("\",");
        json.append("\"recoveryAttempts\":").append(r.recoveryAttempts()).append(',');
        json.append("\"updatedAtEpochMs\":").append(r.updatedAtEpochMs());
        if (r.errorMessage() != null && !r.errorMessage().isBlank()) {
            json.append(",\"error\":\"").append(escapeJson(r.errorMessage())).append('"');
        }
        if (progress != null) {
            json.append(",\"windowId\":").append(progress.windowId());
            json.append(",\"tSimUs\":").append(progress.tSimUs());
            json.append(",\"checkpointsCommitted\":").append(progress.checkpointsCommitted());
            json.append(",\"lastCheckpointWindowId\":").append(progress.lastCheckpointWindowId());
            json.append(String.format(Locale.ROOT, ",\"lastBarrierWaitMs\":%.3f", progress.lastBarrierWaitMs()));
            json.append(String.format(Locale.ROOT, ",\"liveThroughputEps\":%.2f", progress.throughputEps()));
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
    }

    private static CoordinatorGrpcService.RunProgressEvent progressFromRecord(RunRecord r) {
        SimulationStats stats = r.result();
        String sigStr = null;
        long totalEvents = 0L;
        if (stats != null) {
            SimulationSignature sig = stats.signature();
            totalEvents = stats.totalEventsProcessed();
            sigStr = sig.eventCount() + ":" + sig.eventHashXor() + ":" + sig.eventHashSum()
                    + ":" + sig.stateHashXor() + ":" + sig.stateHashSum();
        }
        return new CoordinatorGrpcService.RunProgressEvent(
                r.request().runId(),
                r.status(),
                r.recoveryAttempts() + 1L,
                r.recoveryAttempts(),
                0L,
                stats != null ? stats.makespanUs() : 0L,
                0L,
                totalEvents,
                0L,
                -1L,
                0.0,
                0.0,
                sigStr,
                r.errorMessage(),
                r.updatedAtEpochMs()
        );
    }

    private static void writeSseEvent(OutputStream out, CoordinatorGrpcService.RunProgressEvent ev)
            throws IOException {
        String eventName = isTerminalStatus(ev.status()) ? "complete" : "progress";
        StringBuilder sb = new StringBuilder(256);
        sb.append("event: ").append(eventName).append('\n');
        sb.append("data: {")
                .append("\"runId\":\"").append(escapeJson(ev.runId())).append("\",")
                .append("\"status\":\"").append(ev.status().name()).append("\",")
                .append("\"attemptId\":").append(ev.attemptId()).append(',')
                .append("\"recoveryAttempts\":").append(ev.recoveryAttempts()).append(',')
                .append("\"windowId\":").append(ev.windowId()).append(',')
                .append("\"tSimUs\":").append(ev.tSimUs()).append(',')
                .append("\"eventsInWindow\":").append(ev.eventsInWindow()).append(',')
                .append("\"eventsProcessed\":").append(ev.eventsProcessed()).append(',')
                .append("\"checkpointsCommitted\":").append(ev.checkpointsCommitted()).append(',')
                .append("\"lastCheckpointWindowId\":").append(ev.lastCheckpointWindowId()).append(',')
                .append(String.format(Locale.ROOT, "\"lastBarrierWaitMs\":%.3f,", ev.lastBarrierWaitMs()))
                .append(String.format(Locale.ROOT, "\"throughputEps\":%.2f,", ev.throughputEps()))
                .append("\"timestampMs\":").append(ev.timestampMs());
        if (ev.signature() != null && !ev.signature().isBlank()) {
            sb.append(",\"signature\":\"").append(escapeJson(ev.signature())).append('"');
        }
        if (ev.error() != null && !ev.error().isBlank()) {
            sb.append(",\"error\":\"").append(escapeJson(ev.error())).append('"');
        }
        sb.append("}\n\n");
        out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private static boolean isTerminalStatus(RunStatus status) {
        return status == RunStatus.COMPLETED || status == RunStatus.FAILED || status == RunStatus.REJECTED;
    }

    private static boolean handleCorsPreflight(HttpExchange ex) throws IOException {
        if ("OPTIONS".equalsIgnoreCase(ex.getRequestMethod())) {
            addCorsHeaders(ex);
            ex.sendResponseHeaders(204, -1);
            ex.close();
            return true;
        }
        return false;
    }

    private static void addCorsHeaders(HttpExchange ex) {
        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, Accept");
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
        addCorsHeaders(ex);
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
