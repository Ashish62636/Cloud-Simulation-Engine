package com.cloudsim.coordinator;

import com.cloudsim.checkpoint.CheckpointStore;
import com.cloudsim.checkpoint.CoordinatorCheckpoint;
import com.cloudsim.checkpoint.GlobalCheckpointMarker;
import com.cloudsim.core.SimulationSignature;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.CoordinatorMessage;
import com.cloudsim.proto.v1.RegisterWorker;
import com.cloudsim.proto.v1.RestorePartition;
import com.cloudsim.proto.v1.Shutdown;
import com.cloudsim.proto.v1.SimulationCoordinatorServiceGrpc;
import com.cloudsim.proto.v1.WindowStart;
import com.cloudsim.proto.v1.WorkerMessage;
import io.grpc.stub.StreamObserver;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * gRPC bidirectional-streaming service hosting pooled worker registration, Redis/in-memory run
 * queueing, gang-scheduled barrier runs, atomic checkpoints, and bounded crash recovery.
 */
public final class CoordinatorGrpcService
        extends SimulationCoordinatorServiceGrpc.SimulationCoordinatorServiceImplBase
        implements AutoCloseable {

    public static final int DEFAULT_MAX_WORKER_REPLICAS = 16;
    public static final long DEFAULT_HEARTBEAT_TIMEOUT_MS = 15_000L;

    private static final Logger LOG = Logger.getLogger(CoordinatorGrpcService.class.getName());

    private final RunQueueStore queueStore;
    private final CheckpointStore checkpointStore;
    private final int maxWorkerReplicas;
    private final long heartbeatTimeoutMs;

    private final Object poolLock = new Object();
    private final Deque<GrpcWorkerChannel> idleWorkers = new ArrayDeque<>();
    private final List<GrpcWorkerChannel> allConnectedWorkers = new ArrayList<>();
    private final Map<String, CompletableFuture<SimulationStats>> runFutures = new HashMap<>();
    private final Map<String, ActiveRunState> activeRuns = new HashMap<>();
    private final List<RecoveringRun> recoveringRuns = new ArrayList<>();
    private final Set<String> cancelledRuns = new HashSet<>();
    private final Map<String, CopyOnWriteArrayList<Consumer<RunProgressEvent>>> progressSubscribers =
            new ConcurrentHashMap<>();
    private final Map<String, RunProgressEvent> latestProgressByRun = new ConcurrentHashMap<>();
    private final Map<String, Long> lastProgressEmitMs = new ConcurrentHashMap<>();

    private final ExecutorService runExecutor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "coordinator-run");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService heartbeatMonitor;
    private volatile boolean closed;

    private final AtomicLong completedRunsTotal = new AtomicLong();
    private final AtomicLong failedRunsTotal = new AtomicLong();
    private final AtomicLong rejectedRunsTotal = new AtomicLong();
    private final AtomicLong recoveryAttemptsTotal = new AtomicLong();
    private final CoordinatorMetrics metrics = new CoordinatorMetrics();

    public CoordinatorGrpcService() {
        this(new InMemoryRunQueueStore(), null, DEFAULT_MAX_WORKER_REPLICAS, DEFAULT_HEARTBEAT_TIMEOUT_MS);
    }

    public CoordinatorGrpcService(
            RunQueueStore queueStore,
            CheckpointStore checkpointStore,
            int maxWorkerReplicas,
            long heartbeatTimeoutMs) {
        this.queueStore = Objects.requireNonNull(queueStore, "queueStore must not be null");
        this.checkpointStore = checkpointStore;
        if (maxWorkerReplicas < 1) {
            throw new IllegalArgumentException("maxWorkerReplicas must be >= 1");
        }
        this.maxWorkerReplicas = maxWorkerReplicas;
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        this.metrics.bindSnapshot(this::metricsSnapshot);
        this.heartbeatMonitor = heartbeatTimeoutMs > 0
                ? Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread t = new Thread(r, "coordinator-hb-monitor");
                    t.setDaemon(true);
                    return t;
                })
                : null;
        if (this.heartbeatMonitor != null) {
            long checkPeriodMs = Math.max(200L, Math.min(1_000L, heartbeatTimeoutMs / 3L));
            this.heartbeatMonitor.scheduleAtFixedRate(
                    this::checkWorkerHeartbeats, checkPeriodMs, checkPeriodMs, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Re-queues any runs marked {@code RUNNING} or {@code RECOVERING} in {@link RunQueueStore} after
     * a coordinator crash/restart so incoming workers automatically resume from committed checkpoints.
     */
    public void resumeIncompleteRuns() {
        List<RunRecord> incomplete = queueStore.listIncompleteActiveRuns();
        if (incomplete.isEmpty()) {
            return;
        }
        synchronized (poolLock) {
            for (RunRecord rec : incomplete) {
                RunRequest req = rec.request();
                CompletableFuture<SimulationStats> fut =
                        runFutures.computeIfAbsent(req.runId(), id -> new CompletableFuture<>());
                int nextAttempt = Math.max(2, rec.recoveryAttempts() + 2);
                ActiveRunState state = new ActiveRunState(
                        req, fut, nextAttempt, rec.recoveryAttempts() + 1);
                recoveringRuns.add(new RecoveringRun(state));
                queueStore.updateStatus(
                        req.runId(), RunStatus.RECOVERING, state.recoveryAttempts, null, null);
                LOG.info("Re-queued incomplete run " + req.runId()
                        + " for checkpoint recovery attempt=" + nextAttempt);
            }
            tryScheduleLocked();
        }
    }

    public int idleWorkerCount() {
        synchronized (poolLock) {
            return idleWorkers.size();
        }
    }

    public int maxWorkerReplicas() {
        return maxWorkerReplicas;
    }

    public int workersDemand() {
        synchronized (poolLock) {
            int busy = 0;
            for (ActiveRunState s : activeRuns.values()) {
                busy += s.requiredWorkers();
            }
            int heldByRecovering = 0;
            int missingForRecovering = 0;
            for (RecoveringRun r : recoveringRuns) {
                heldByRecovering += r.heldCount();
                missingForRecovering += r.missingCount();
            }
            int pending = queueStore.pendingWorkersNeeded();
            return busy + heldByRecovering + missingForRecovering + pending;
        }
    }

    public Optional<RunRecord> findRun(String runId) {
        return queueStore.findRun(runId);
    }

    public List<RunRecord> listAllRuns() {
        return queueStore.listAllRuns();
    }

    public Optional<RunProgressEvent> latestRunProgress(String runId) {
        return Optional.ofNullable(latestProgressByRun.get(runId));
    }

    public AutoCloseable subscribeRunProgress(String runId, Consumer<RunProgressEvent> listener) {
        CopyOnWriteArrayList<Consumer<RunProgressEvent>> list = progressSubscribers.computeIfAbsent(
                runId, id -> new CopyOnWriteArrayList<>());
        list.add(listener);
        return () -> {
            list.remove(listener);
            if (list.isEmpty()) {
                progressSubscribers.remove(runId, list);
            }
        };
    }

    public boolean cancelRun(String runId) {
        BarrierRunSession sessionToFail = null;
        CompletableFuture<SimulationStats> futureToFail = null;
        RunRecord existing;
        synchronized (poolLock) {
            Optional<RunRecord> recOpt = queueStore.findRun(runId);
            if (recOpt.isEmpty()) {
                return false;
            }
            existing = recOpt.get();
            if (existing.status() == RunStatus.COMPLETED
                    || existing.status() == RunStatus.FAILED
                    || existing.status() == RunStatus.REJECTED) {
                return false;
            }
            cancelledRuns.add(runId);
            ActiveRunState active = activeRuns.get(runId);
            if (active != null && active.slots != null) {
                for (GrpcWorkerChannel w : active.slots) {
                    if (w != null && w.activeSession != null) {
                        sessionToFail = w.activeSession;
                        break;
                    }
                }
            }
            if (sessionToFail == null) {
                recoveringRuns.removeIf(rr -> rr.state.request.runId().equals(runId));
                futureToFail = runFutures.remove(runId);
                failedRunsTotal.incrementAndGet();
                queueStore.updateStatus(
                        runId, RunStatus.FAILED, existing.recoveryAttempts(), "Cancelled by user", null);
            }
        }
        if (sessionToFail != null) {
            sessionToFail.fail(new IllegalStateException("Cancelled by user"));
            return true;
        }
        if (futureToFail != null) {
            futureToFail.completeExceptionally(new IllegalStateException("Cancelled by user"));
        }
        publishStatusEvent(runId, RunStatus.FAILED, existing.recoveryAttempts() + 1L,
                existing.recoveryAttempts(), "Cancelled by user", null);
        return true;
    }

    public ClusterSnapshot clusterSnapshot() {
        synchronized (poolLock) {
            MetricsSnapshot snap = metricsSnapshot();
            Map<GrpcWorkerChannel, WorkerAssignment> assigned = new HashMap<>();
            for (Map.Entry<String, ActiveRunState> entry : activeRuns.entrySet()) {
                ActiveRunState st = entry.getValue();
                if (st.slots != null) {
                    for (int p = 0; p < st.slots.length; p++) {
                        if (st.slots[p] != null) {
                            String role = p == 0 ? "Broker"
                                    : st.slots.length == 2 ? "Hosts" : "Host shard";
                            assigned.put(st.slots[p],
                                    new WorkerAssignment("RUNNING", entry.getKey(), p, role, 100));
                        }
                    }
                }
            }
            for (RecoveringRun rr : recoveringRuns) {
                for (int p = 0; p < rr.slots.length; p++) {
                    if (rr.slots[p] != null) {
                        assigned.put(rr.slots[p],
                                new WorkerAssignment("RECOVERING", rr.state.request.runId(), p, "Restoring", 50));
                    }
                }
            }
            List<WorkerSlotView> workers = new ArrayList<>(allConnectedWorkers.size());
            for (GrpcWorkerChannel ch : allConnectedWorkers) {
                WorkerAssignment a = assigned.get(ch);
                if (a != null) {
                    workers.add(new WorkerSlotView(
                            ch.workerPodId(), a.state, a.runId, a.partitionId, a.role,
                            a.deletionCost, ch.lastHeartbeatMs));
                } else {
                    workers.add(new WorkerSlotView(
                            ch.workerPodId(), "IDLE", "", -1, "Standby", 0, ch.lastHeartbeatMs));
                }
            }
            return new ClusterSnapshot(maxWorkerReplicas, snap, workers);
        }
    }

    public CoordinatorMetrics metrics() {
        return metrics;
    }

    public String scrapePrometheusMetrics() {
        return metrics.scrape();
    }

    public MetricsSnapshot metricsSnapshot() {
        synchronized (poolLock) {
            int connected = allConnectedWorkers.size();
            int idle = idleWorkers.size();
            int busy = 0;
            for (ActiveRunState s : activeRuns.values()) {
                busy += s.requiredWorkers();
            }
            for (RecoveringRun r : recoveringRuns) {
                busy += r.heldCount();
            }
            int pending = queueStore.pendingRunCount();
            int recovering = recoveringRuns.size();
            int demand = workersDemand();
            long wins = metrics.windowsCompletedCount();
            long evs = metrics.eventsProcessedCount();
            double avgEvents = wins == 0L ? 0.0 : (double) evs / wins;
            return new MetricsSnapshot(
                    connected,
                    idle,
                    busy,
                    demand,
                    pending,
                    recovering,
                    completedRunsTotal.get(),
                    failedRunsTotal.get(),
                    rejectedRunsTotal.get(),
                    recoveryAttemptsTotal.get(),
                    wins,
                    avgEvents
            );
        }
    }

    /**
     * Submits a run to the durable coordinator queue after enforcing {@code 1 <= N <= maxWorkerReplicas}.
     */
    public CompletableFuture<SimulationStats> submitRun(RunRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        int n = request.config().workerCount();
        if (n < 1 || n > maxWorkerReplicas) {
            rejectedRunsTotal.incrementAndGet();
            String msg = "Requested workerCount=" + n
                    + " exceeds cluster limit [1, " + maxWorkerReplicas + "]";
            queueStore.recordRejected(request, msg);
            publishStatusEvent(request.runId(), RunStatus.REJECTED, 1L, 0, msg, null);
            return CompletableFuture.failedFuture(new IllegalArgumentException(msg));
        }
        CompletableFuture<SimulationStats> future = new CompletableFuture<>();
        synchronized (poolLock) {
            if (closed) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Coordinator is shutting down"));
            }
            runFutures.put(request.runId(), future);
            queueStore.enqueuePending(request);
            publishStatusEvent(request.runId(), RunStatus.PENDING, 1L, 0, null, null);
            tryScheduleLocked();
        }
        return future;
    }

    @Override
    public StreamObserver<WorkerMessage> runSimulation(
            StreamObserver<CoordinatorMessage> responseObserver) {
        GrpcWorkerChannel channel = new GrpcWorkerChannel(responseObserver);

        return new StreamObserver<>() {
            @Override
            public void onNext(WorkerMessage message) {
                channel.touchHeartbeat();
                switch (message.getPayloadCase()) {
                    case REGISTER_WORKER -> handleRegister(channel, message.getRegisterWorker());
                    case WINDOW_DONE -> {
                        BarrierRunSession session = channel.activeSession;
                        if (session != null) {
                            session.onWindowDone(message.getWindowDone());
                        }
                    }
                    case PARTITION_SUMMARY -> {
                        BarrierRunSession session = channel.activeSession;
                        if (session != null) {
                            session.onPartitionSummary(message.getPartitionSummary());
                        }
                    }
                    case CHECKPOINT_ACK -> {
                        BarrierRunSession session = channel.activeSession;
                        if (session != null) {
                            session.onCheckpointAck(message.getCheckpointAck());
                        }
                    }
                    case RESTORE_ACK -> {
                        BarrierRunSession session = channel.activeSession;
                        if (session != null) {
                            session.onRestoreAck(message.getRestoreAck());
                        }
                    }
                    case HEARTBEAT, PAYLOAD_NOT_SET -> {
                        // Heartbeat timestamp already updated by touchHeartbeat()
                    }
                }
            }

            @Override
            public void onError(Throwable t) {
                channel.markClosed();
                handleDisconnect(channel, t);
            }

            @Override
            public void onCompleted() {
                channel.complete();
                handleDisconnect(channel, new IllegalStateException("Worker stream closed"));
            }
        };
    }

    private void handleRegister(GrpcWorkerChannel channel, RegisterWorker msg) {
        channel.workerPodId = msg.getWorkerPodId();
        channel.touchHeartbeat();
        synchronized (poolLock) {
            if (closed) {
                channel.complete();
                return;
            }
            if (!allConnectedWorkers.contains(channel)) {
                allConnectedWorkers.add(channel);
            }
            if (channel.activeSession == null && !idleWorkers.contains(channel)) {
                idleWorkers.addLast(channel);
            }
            LOG.info("Registered worker pod=" + channel.workerPodId
                    + " idle=" + idleWorkers.size() + " connected=" + allConnectedWorkers.size());
            tryScheduleLocked();
        }
    }

    private void handleDisconnect(GrpcWorkerChannel channel, Throwable cause) {
        BarrierRunSession active;
        synchronized (poolLock) {
            idleWorkers.remove(channel);
            allConnectedWorkers.remove(channel);
            for (RecoveringRun rr : recoveringRuns) {
                rr.clearSlotIfMatch(channel);
            }
            active = channel.activeSession;
        }
        if (active != null) {
            active.fail(cause);
        }
    }

    private void checkWorkerHeartbeats() {
        if (closed || heartbeatTimeoutMs <= 0L) {
            return;
        }
        long now = System.currentTimeMillis();
        List<GrpcWorkerChannel> timedOut = new ArrayList<>();
        synchronized (poolLock) {
            for (ActiveRunState state : activeRuns.values()) {
                for (GrpcWorkerChannel w : state.slots) {
                    if (w != null && !w.isClosed() && (now - w.lastHeartbeatMs) > heartbeatTimeoutMs) {
                        timedOut.add(w);
                    }
                }
            }
        }
        for (GrpcWorkerChannel dead : timedOut) {
            LOG.warning("Worker heartbeat timeout detected for pod=" + dead.workerPodId());
            dead.markClosed();
            handleDisconnect(dead, new TimeoutException(
                    "Worker heartbeat timeout after " + heartbeatTimeoutMs + "ms: " + dead.workerPodId()));
        }
    }

    private void tryScheduleLocked() {
        if (closed) {
            return;
        }
        // Priority 1: Fill recovering runs waiting for replacement workers
        Iterator<RecoveringRun> recIt = recoveringRuns.iterator();
        while (recIt.hasNext()) {
            RecoveringRun rec = recIt.next();
            for (int p = 0; p < rec.slots.length; p++) {
                GrpcWorkerChannel existing = rec.slots[p];
                if (existing != null && (!allConnectedWorkers.contains(existing) || existing.isClosed())) {
                    rec.slots[p] = null;
                }
                if (rec.slots[p] == null && !idleWorkers.isEmpty()) {
                    rec.slots[p] = idleWorkers.pollFirst();
                }
            }
            if (rec.isComplete()) {
                recIt.remove();
                rec.state.slots = rec.slots;
                launchAttemptLocked(rec.state);
            }
        }

        // Priority 2: Gang-schedule head of pending run queue
        while (true) {
            Optional<RunRequest> headOpt = queueStore.peekPending();
            if (headOpt.isEmpty()) {
                return;
            }
            RunRequest head = headOpt.get();
            if (cancelledRuns.contains(head.runId())) {
                queueStore.pollPending();
                continue;
            }
            int required = head.config().workerCount();
            if (idleWorkers.size() < required) {
                return;
            }
            queueStore.pollPending();
            CompletableFuture<SimulationStats> fut =
                    runFutures.computeIfAbsent(head.runId(), id -> new CompletableFuture<>());
            ActiveRunState state = new ActiveRunState(head, fut, 1L, 0);
            state.slots = new GrpcWorkerChannel[required];
            for (int i = 0; i < required; i++) {
                state.slots[i] = idleWorkers.pollFirst();
            }
            launchAttemptLocked(state);
        }
    }

    private void launchAttemptLocked(ActiveRunState state) {
        RunRequest req = state.request;
        activeRuns.put(req.runId(), state);
        queueStore.updateStatus(req.runId(), RunStatus.RUNNING, state.recoveryAttempts, null, null);

        CoordinatorCheckpoint restored = null;
        if (state.attemptId > 1L && checkpointStore != null) {
            try {
                Optional<GlobalCheckpointMarker> marker =
                        checkpointStore.findLatestCommittedMarker(req.runId());
                if (marker.isPresent()) {
                    restored = checkpointStore.loadCoordinatorCheckpoint(
                            req.runId(), marker.get().windowId());
                }
            } catch (Exception ex) {
                LOG.log(Level.WARNING, "Failed to load checkpoint for run " + req.runId()
                        + "; rolling back to window 0", ex);
                restored = null;
            }
        }

        List<WorkerChannel> workerViews = List.of(state.slots);
        BarrierRunSession session = new BarrierRunSession(
                req, workerViews, checkpointStore, state.attemptId, restored, metrics);
        session.setProgressListener(snap -> publishWindowProgress(state, snap));
        for (GrpcWorkerChannel w : state.slots) {
            w.activeSession = session;
        }
        publishStatusEvent(req.runId(), RunStatus.RUNNING, state.attemptId,
                state.recoveryAttempts, null, null);

        LOG.info("Launching run=" + req.runId() + " attempt=" + state.attemptId
                + " workers=" + state.requiredWorkers()
                + (restored != null ? " restoreWindow=" + restored.windowId() : ""));
        runExecutor.execute(() -> executeSessionLifecycle(state, session));
    }

    private void executeSessionLifecycle(ActiveRunState state, BarrierRunSession session) {
        RunRequest req = state.request;
        try {
            SimulationStats stats = session.executeBlocking();
            completedRunsTotal.incrementAndGet();
            queueStore.updateStatus(
                    req.runId(), RunStatus.COMPLETED, state.recoveryAttempts, null, stats);
            LOG.info("Completed run=" + req.runId() + " windows=" + session.totalWindowsExecuted()
                    + " events=" + stats.totalEventsProcessed()
                    + " recoveryAttempts=" + state.recoveryAttempts);

            synchronized (poolLock) {
                activeRuns.remove(req.runId());
                runFutures.remove(req.runId());
                for (GrpcWorkerChannel w : state.slots) {
                    if (w != null && allConnectedWorkers.contains(w) && !w.isClosed()) {
                        w.activeSession = null;
                        if (!idleWorkers.contains(w)) {
                            idleWorkers.addLast(w);
                        }
                    }
                }
                tryScheduleLocked();
            }
            publishStatusEvent(req.runId(), RunStatus.COMPLETED, state.attemptId,
                    state.recoveryAttempts, null, stats);
            state.resultFuture.complete(stats);
        } catch (Throwable ex) {
            session.fail(ex);

            boolean canRecover;
            synchronized (poolLock) {
                activeRuns.remove(req.runId());
                canRecover = !closed && !cancelledRuns.contains(req.runId())
                        && state.recoveryAttempts < req.maxRecoveryAttempts();
                if (canRecover) {
                    state.recoveryAttempts++;
                    state.attemptId++;
                    recoveryAttemptsTotal.incrementAndGet();
                    GrpcWorkerChannel[] nextSlots = new GrpcWorkerChannel[state.slots.length];
                    for (int p = 0; p < state.slots.length; p++) {
                        GrpcWorkerChannel w = state.slots[p];
                        if (w != null && allConnectedWorkers.contains(w) && !w.isClosed()) {
                            w.activeSession = null;
                            nextSlots[p] = w;
                        }
                    }
                    state.slots = nextSlots;
                    queueStore.updateStatus(
                            req.runId(), RunStatus.RECOVERING, state.recoveryAttempts, ex.getMessage(), null);
                    recoveringRuns.add(new RecoveringRun(state));
                    LOG.warning("Scheduling recovery attempt=" + state.attemptId
                            + " (recovery #" + state.recoveryAttempts + "/" + req.maxRecoveryAttempts()
                            + ") for run " + req.runId() + ": " + ex.getMessage());
                    publishStatusEvent(req.runId(), RunStatus.RECOVERING, state.attemptId,
                            state.recoveryAttempts, ex.getMessage(), null);
                    tryScheduleLocked();
                } else {
                    failedRunsTotal.incrementAndGet();
                    runFutures.remove(req.runId());
                    queueStore.updateStatus(
                            req.runId(), RunStatus.FAILED, state.recoveryAttempts, ex.getMessage(), null);
                    for (GrpcWorkerChannel w : state.slots) {
                        if (w != null && allConnectedWorkers.contains(w) && !w.isClosed()) {
                            w.activeSession = null;
                            if (!idleWorkers.contains(w)) {
                                idleWorkers.addLast(w);
                            }
                        }
                    }
                    publishStatusEvent(req.runId(), RunStatus.FAILED, state.attemptId,
                            state.recoveryAttempts, ex.getMessage(), null);
                    tryScheduleLocked();
                }
            }
            if (!canRecover) {
                state.resultFuture.completeExceptionally(ex);
            }
        }
    }

    public void terminateAllWorkers() {
        List<GrpcWorkerChannel> snapshot;
        synchronized (poolLock) {
            snapshot = new ArrayList<>(allConnectedWorkers);
        }
        Shutdown terminate = Shutdown.newBuilder()
                .setRunId("")
                .setReason("TERMINATE")
                .build();
        for (GrpcWorkerChannel w : snapshot) {
            try {
                w.sendShutdown(terminate);
                w.complete();
            } catch (RuntimeException ignored) {
                // Worker may already have closed
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        if (heartbeatMonitor != null) {
            heartbeatMonitor.shutdownNow();
        }
        List<BarrierRunSession> toFail = new ArrayList<>();
        synchronized (poolLock) {
            for (ActiveRunState state : activeRuns.values()) {
                for (GrpcWorkerChannel w : state.slots) {
                    if (w != null && w.activeSession != null) {
                        toFail.add(w.activeSession);
                        break;
                    }
                }
            }
            IllegalStateException shutdownEx = new IllegalStateException("Coordinator closed");
            for (CompletableFuture<SimulationStats> f : runFutures.values()) {
                f.completeExceptionally(shutdownEx);
            }
            runFutures.clear();
            recoveringRuns.clear();
            activeRuns.clear();
        }
        for (BarrierRunSession s : toFail) {
            s.fail(new IllegalStateException("Coordinator closed"));
        }
        terminateAllWorkers();
        runExecutor.shutdown();
        try {
            runExecutor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            runExecutor.shutdownNow();
        }
        queueStore.close();
    }

    public record MetricsSnapshot(
            int workersConnected,
            int workersIdle,
            int workersBusy,
            int workersDemand,
            int pendingRuns,
            int recoveringRuns,
            long completedRunsTotal,
            long failedRunsTotal,
            long rejectedRunsTotal,
            long recoveryAttemptsTotal,
            long windowsCompletedTotal,
            double eventsPerWindowAvg
    ) {
    }

    public record WorkerSlotView(
            String podId,
            String state,
            String runId,
            int partitionId,
            String role,
            int deletionCost,
            long lastHeartbeatMs
    ) {
    }

    public record ClusterSnapshot(
            int maxWorkerReplicas,
            MetricsSnapshot metrics,
            List<WorkerSlotView> workers
    ) {
    }

    public record RunProgressEvent(
            String runId,
            RunStatus status,
            long attemptId,
            int recoveryAttempts,
            long windowId,
            long tSimUs,
            long eventsInWindow,
            long eventsProcessed,
            long checkpointsCommitted,
            long lastCheckpointWindowId,
            double lastBarrierWaitMs,
            double throughputEps,
            String signature,
            String error,
            long timestampMs
    ) {
    }

    private record WorkerAssignment(
            String state,
            String runId,
            int partitionId,
            String role,
            int deletionCost
    ) {
    }

    private void publishWindowProgress(
            ActiveRunState state, BarrierRunSession.ProgressSnapshot snap) {
        String runId = snap.runId();
        boolean checkpointHit = snap.lastCheckpointWindowId() == snap.windowId();
        long now = snap.timestampMs();
        Long prevEmit = lastProgressEmitMs.get(runId);
        RunProgressEvent event = new RunProgressEvent(
                runId,
                RunStatus.RUNNING,
                snap.attemptId(),
                state.recoveryAttempts,
                snap.windowId(),
                snap.tSimUs(),
                snap.eventsInWindow(),
                snap.totalEventsProcessed(),
                snap.checkpointsCommitted(),
                snap.lastCheckpointWindowId(),
                snap.lastBarrierWaitMs(),
                snap.liveThroughputEps(),
                null,
                null,
                now
        );
        latestProgressByRun.put(runId, event);
        if (!checkpointHit && prevEmit != null && (now - prevEmit) < 150L) {
            return;
        }
        lastProgressEmitMs.put(runId, now);
        notifyProgressSubscribers(runId, event);
    }

    private void publishStatusEvent(
            String runId,
            RunStatus status,
            long attemptId,
            int recoveryAttempts,
            String error,
            SimulationStats stats) {
        RunProgressEvent prev = latestProgressByRun.get(runId);
        String sigStr = null;
        long totalEvents = prev != null ? prev.eventsProcessed() : 0L;
        if (stats != null) {
            SimulationSignature sig = stats.signature();
            totalEvents = stats.totalEventsProcessed();
            sigStr = sig.eventCount() + ":" + sig.eventHashXor() + ":" + sig.eventHashSum()
                    + ":" + sig.stateHashXor() + ":" + sig.stateHashSum();
        }
        RunProgressEvent event = new RunProgressEvent(
                runId,
                status,
                attemptId,
                recoveryAttempts,
                prev != null ? prev.windowId() : 0L,
                prev != null ? prev.tSimUs() : 0L,
                prev != null ? prev.eventsInWindow() : 0L,
                totalEvents,
                prev != null ? prev.checkpointsCommitted() : 0L,
                prev != null ? prev.lastCheckpointWindowId() : -1L,
                prev != null ? prev.lastBarrierWaitMs() : 0.0,
                prev != null ? prev.throughputEps() : 0.0,
                sigStr,
                error,
                System.currentTimeMillis()
        );
        latestProgressByRun.put(runId, event);
        lastProgressEmitMs.put(runId, event.timestampMs());
        notifyProgressSubscribers(runId, event);
    }

    private void notifyProgressSubscribers(String runId, RunProgressEvent event) {
        CopyOnWriteArrayList<Consumer<RunProgressEvent>> listeners = progressSubscribers.get(runId);
        if (listeners == null || listeners.isEmpty()) {
            return;
        }
        for (Consumer<RunProgressEvent> listener : listeners) {
            try {
                listener.accept(event);
            } catch (RuntimeException ignored) {
                // Slow or closed SSE consumers should not disturb simulation loop
            }
        }
    }

    private static final class ActiveRunState {
        final RunRequest request;
        final CompletableFuture<SimulationStats> resultFuture;
        long attemptId;
        int recoveryAttempts;
        GrpcWorkerChannel[] slots;

        ActiveRunState(
                RunRequest request,
                CompletableFuture<SimulationStats> resultFuture,
                long attemptId,
                int recoveryAttempts) {
            this.request = request;
            this.resultFuture = resultFuture;
            this.attemptId = attemptId;
            this.recoveryAttempts = recoveryAttempts;
        }

        int requiredWorkers() {
            return request.config().workerCount();
        }
    }

    private static final class RecoveringRun {
        final ActiveRunState state;
        final GrpcWorkerChannel[] slots;

        RecoveringRun(ActiveRunState state) {
            this.state = state;
            this.slots = state.slots != null
                    ? state.slots
                    : new GrpcWorkerChannel[state.requiredWorkers()];
        }

        void clearSlotIfMatch(GrpcWorkerChannel dead) {
            for (int i = 0; i < slots.length; i++) {
                if (slots[i] == dead) {
                    slots[i] = null;
                }
            }
        }

        int heldCount() {
            int count = 0;
            for (GrpcWorkerChannel w : slots) {
                if (w != null && !w.isClosed()) {
                    count++;
                }
            }
            return count;
        }

        int missingCount() {
            return slots.length - heldCount();
        }

        boolean isComplete() {
            for (GrpcWorkerChannel w : slots) {
                if (w == null || w.isClosed()) {
                    return false;
                }
            }
            return true;
        }
    }

    private static final class GrpcWorkerChannel implements WorkerChannel {
        private final StreamObserver<CoordinatorMessage> outbound;
        private final Object sendLock = new Object();
        private volatile String workerPodId = "unknown";
        private volatile BarrierRunSession activeSession;
        private volatile long lastHeartbeatMs = System.currentTimeMillis();
        private volatile boolean streamClosed;

        GrpcWorkerChannel(StreamObserver<CoordinatorMessage> outbound) {
            this.outbound = outbound;
        }

        @Override
        public String workerPodId() {
            return workerPodId;
        }

        void touchHeartbeat() {
            this.lastHeartbeatMs = System.currentTimeMillis();
        }

        boolean isClosed() {
            return streamClosed;
        }

        @Override
        public void sendAssignPartition(AssignPartition msg) {
            send(CoordinatorMessage.newBuilder().setAssignPartition(msg).build());
        }

        @Override
        public void sendWindowStart(WindowStart msg) {
            send(CoordinatorMessage.newBuilder().setWindowStart(msg).build());
        }

        @Override
        public void sendCheckpoint(Checkpoint msg) {
            send(CoordinatorMessage.newBuilder().setCheckpoint(msg).build());
        }

        @Override
        public void sendRestorePartition(RestorePartition msg) {
            send(CoordinatorMessage.newBuilder().setRestorePartition(msg).build());
        }

        @Override
        public void sendShutdown(Shutdown msg) {
            send(CoordinatorMessage.newBuilder().setShutdown(msg).build());
        }

        private void send(CoordinatorMessage msg) {
            synchronized (sendLock) {
                if (!streamClosed) {
                    outbound.onNext(msg);
                }
            }
        }

        void complete() {
            synchronized (sendLock) {
                if (!streamClosed) {
                    streamClosed = true;
                    try {
                        outbound.onCompleted();
                    } catch (RuntimeException ignored) {
                        // Stream may already be half-closed
                    }
                }
            }
        }

        void markClosed() {
            synchronized (sendLock) {
                streamClosed = true;
            }
        }
    }
}
