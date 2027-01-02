package com.cloudsim.coordinator;

import com.cloudsim.checkpoint.CheckpointStore;
import com.cloudsim.checkpoint.CoordinatorCheckpoint;
import com.cloudsim.checkpoint.GlobalCheckpointMarker;
import com.cloudsim.core.PartitionRouter;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.partition.PartitionSummaryData;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.CheckpointAck;
import com.cloudsim.proto.v1.EventProto;
import com.cloudsim.proto.v1.PartitionSummary;
import com.cloudsim.proto.v1.ProtoCodec;
import com.cloudsim.proto.v1.RestoreAck;
import com.cloudsim.proto.v1.RestorePartition;
import com.cloudsim.proto.v1.Shutdown;
import com.cloudsim.proto.v1.WindowDone;
import com.cloudsim.proto.v1.WindowStart;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Barrier-window synchronization state machine for one execution attempt of a simulation run
 * across {@code N} assigned {@link WorkerChannel}s, supporting periodic atomic checkpointing
 * and deterministic rollback restore.
 */
public final class BarrierRunSession {

    private final RunRequest request;
    private final List<WorkerChannel> workers;
    private final int workerCount;
    private final CheckpointStore checkpointStore;
    private final CoordinatorCheckpoint restoredCheckpoint;
    private final CoordinatorMetrics metrics;
    private final CompletableFuture<SimulationStats> resultFuture = new CompletableFuture<>();

    private final Object lock = new Object();
    private long activeWindowId = -1L;
    private final long activeAttemptId;
    private long[] nextLocalTimes;
    private List<List<RemoteEvent>> inboundBuffers;

    private PartitionAccumulator[] windowAccumulators;
    private CompletableFuture<Void> currentWindowLatch;

    private long checkpointWindowId = -1L;
    private boolean[] checkpointAcks;
    private CompletableFuture<Void> checkpointLatch;

    private boolean[] restoreAcks;
    private CompletableFuture<Void> restoreLatch;

    private final PartitionSummaryData[] partitionSummaries;
    private int summariesReceived;
    private CompletableFuture<Void> summariesLatch;

    private long totalWindowsExecuted;
    private long totalEventsProcessedInSession;
    private long checkpointsCommitted;
    private long lastCheckpointWindowId = -1L;
    private volatile ProgressSnapshot latestProgress;
    private volatile ProgressListener progressListener;
    private long duplicateFramesIgnored;
    private long staleFramesIgnored;
    private boolean terminated;

    public record ProgressSnapshot(
            String runId,
            long attemptId,
            long windowId,
            long tSimUs,
            long eventsInWindow,
            long totalEventsProcessed,
            long windowsExecuted,
            long checkpointsCommitted,
            long lastCheckpointWindowId,
            double lastBarrierWaitMs,
            double liveThroughputEps,
            long timestampMs
    ) {
    }

    @FunctionalInterface
    public interface ProgressListener {
        void onProgress(ProgressSnapshot snapshot);
    }

    public void setProgressListener(ProgressListener listener) {
        this.progressListener = listener;
    }

    public ProgressSnapshot latestProgress() {
        return latestProgress;
    }

    public BarrierRunSession(RunRequest request, List<WorkerChannel> workers) {
        this(request, workers, null, 1L, null);
    }

    public BarrierRunSession(
            RunRequest request,
            List<WorkerChannel> workers,
            CheckpointStore checkpointStore,
            long attemptId,
            CoordinatorCheckpoint restoredCheckpoint) {
        this(request, workers, checkpointStore, attemptId, restoredCheckpoint, null);
    }

    public BarrierRunSession(
            RunRequest request,
            List<WorkerChannel> workers,
            CheckpointStore checkpointStore,
            long attemptId,
            CoordinatorCheckpoint restoredCheckpoint,
            CoordinatorMetrics metrics) {
        this.request = Objects.requireNonNull(request, "request must not be null");
        this.workers = List.copyOf(Objects.requireNonNull(workers, "workers must not be null"));
        this.workerCount = request.config().workerCount();
        if (this.workers.size() != workerCount) {
            throw new IllegalArgumentException(
                    "Expected " + workerCount + " workers, got " + this.workers.size());
        }
        if (attemptId < 1L) {
            throw new IllegalArgumentException("attemptId must be >= 1");
        }
        this.checkpointStore = checkpointStore;
        this.activeAttemptId = attemptId;
        this.restoredCheckpoint = restoredCheckpoint;
        this.metrics = metrics;
        this.nextLocalTimes = new long[workerCount];
        Arrays.fill(this.nextLocalTimes, Long.MAX_VALUE);
        this.inboundBuffers = emptyPartitionLists(workerCount);
        this.partitionSummaries = new PartitionSummaryData[workerCount];
    }

    public String runId() {
        return request.runId();
    }

    public long activeAttemptId() {
        return activeAttemptId;
    }

    public CompletableFuture<SimulationStats> resultFuture() {
        return resultFuture;
    }

    public long totalWindowsExecuted() {
        synchronized (lock) {
            return totalWindowsExecuted;
        }
    }

    public long totalEventsProcessedInSession() {
        synchronized (lock) {
            return totalEventsProcessedInSession;
        }
    }

    public long checkpointsCommitted() {
        synchronized (lock) {
            return checkpointsCommitted;
        }
    }

    public long duplicateFramesIgnored() {
        synchronized (lock) {
            return duplicateFramesIgnored;
        }
    }

    public long staleFramesIgnored() {
        synchronized (lock) {
            return staleFramesIgnored;
        }
    }

    /**
     * Executes the distributed simulation (from window 0 or from {@code restoredCheckpoint})
     * through barrier windows, periodic checkpoints, and summary aggregation.
     */
    public SimulationStats executeBlocking() throws Exception {
        RunConfig config = request.config();
        ScenarioSpec scenario = request.scenario();

        for (int p = 0; p < workerCount; p++) {
            AssignPartition assign = ProtoCodec.toAssignPartition(
                    request.runId(),
                    p,
                    config,
                    scenario,
                    request.vmPolicy(),
                    request.cloudletScheduler()
            );
            workers.get(p).sendAssignPartition(assign);
        }

        long nextTStart;
        long windowId;
        if (restoredCheckpoint != null) {
            CompletableFuture<Void> rLatch;
            synchronized (lock) {
                if (terminated) {
                    throw new IllegalStateException("Run aborted before restore");
                }
                this.restoreAcks = new boolean[workerCount];
                this.restoreLatch = new CompletableFuture<>();
                rLatch = this.restoreLatch;
            }
            for (int p = 0; p < workerCount; p++) {
                workers.get(p).sendRestorePartition(RestorePartition.newBuilder()
                        .setRunId(request.runId())
                        .setPartitionId(p)
                        .setWindowId(restoredCheckpoint.windowId())
                        .setAttemptId(activeAttemptId)
                        .build());
            }
            awaitFuture(rLatch, request.windowTimeoutMs(),
                    "Timed out waiting for RestoreAck on windowId=" + restoredCheckpoint.windowId());

            synchronized (lock) {
                long[] savedTimes = restoredCheckpoint.nextLocalTimes();
                for (int p = 0; p < workerCount; p++) {
                    this.nextLocalTimes[p] = savedTimes[p];
                }
                this.inboundBuffers = copyBuffers(restoredCheckpoint.inboundBuffers());
            }
            nextTStart = restoredCheckpoint.nextTStartUs();
            windowId = restoredCheckpoint.windowId() + 1L;
        } else {
            nextTStart = computeInitialStartTime(scenario);
            windowId = 0L;
        }

        long lookahead = config.networkLatencyTicks();
        long sessionStartNs = System.nanoTime();

        while (nextTStart != Long.MAX_VALUE) {
            long tEnd = nextTStart > Long.MAX_VALUE - lookahead
                    ? Long.MAX_VALUE
                    : nextTStart + lookahead;

            List<List<RemoteEvent>> dispatchBuffers;
            CompletableFuture<Void> windowLatch;
            long attemptId;

            synchronized (lock) {
                if (terminated) {
                    throw new IllegalStateException("Run aborted before window " + windowId);
                }
                this.activeWindowId = windowId;
                attemptId = this.activeAttemptId;
                this.windowAccumulators = new PartitionAccumulator[workerCount];
                for (int p = 0; p < workerCount; p++) {
                    this.windowAccumulators[p] = new PartitionAccumulator();
                }
                this.currentWindowLatch = new CompletableFuture<>();
                windowLatch = this.currentWindowLatch;
                dispatchBuffers = this.inboundBuffers;
                this.inboundBuffers = emptyPartitionLists(workerCount);
            }

            long barrierStartNs = System.nanoTime();
            for (int p = 0; p < workerCount; p++) {
                List<RemoteEvent> inbound = dispatchBuffers.get(p);
                Collections.sort(inbound);
                sendChunkedWindowStart(p, windowId, attemptId, nextTStart, tEnd, inbound);
            }

            awaitFuture(windowLatch, request.windowTimeoutMs(),
                    "Timed out waiting for WindowDone on windowId=" + windowId);
            long barrierWaitNs = System.nanoTime() - barrierStartNs;

            boolean triggerCheckpoint;
            CompletableFuture<Void> ckptLatch = null;
            long savedNextTStart = Long.MAX_VALUE;
            long[] savedNextLocalTimes = null;
            List<List<RemoteEvent>> savedInboundBuffers = null;
            long eventsInWindow = 0L;

            synchronized (lock) {
                if (terminated) {
                    throw new IllegalStateException("Run aborted after window " + windowId);
                }
                totalWindowsExecuted++;
                for (int p = 0; p < workerCount; p++) {
                    PartitionAccumulator acc = windowAccumulators[p];
                    eventsInWindow += acc.eventsProcessedInWindow;
                    totalEventsProcessedInSession += acc.eventsProcessedInWindow;
                    nextLocalTimes[p] = acc.hasNextLocalEvent ? acc.nextLocalEventTimeUs : Long.MAX_VALUE;
                    for (RemoteEvent out : acc.outgoingEvents) {
                        int dest = destinationPartition(out.event().targetEntityId());
                        inboundBuffers.get(dest).add(out);
                    }
                }
                nextTStart = computeGlobalLowerBound();

                long interval = request.checkpointIntervalWindows();
                triggerCheckpoint = checkpointStore != null
                        && interval > 0L
                        && ((windowId + 1L) % interval == 0L)
                        && nextTStart != Long.MAX_VALUE;
                if (triggerCheckpoint) {
                    this.checkpointWindowId = windowId;
                    this.checkpointAcks = new boolean[workerCount];
                    this.checkpointLatch = new CompletableFuture<>();
                    ckptLatch = this.checkpointLatch;
                    savedNextTStart = nextTStart;
                    savedNextLocalTimes = Arrays.copyOf(nextLocalTimes, workerCount);
                    savedInboundBuffers = copyBuffers(inboundBuffers);
                }
            }
            if (metrics != null) {
                metrics.recordBarrierWindow(barrierWaitNs, eventsInWindow);
            }
            emitProgress(windowId, tEnd, eventsInWindow, barrierWaitNs, sessionStartNs);

            if (triggerCheckpoint) {
                long ckptStartNs = System.nanoTime();
                Checkpoint ckptMsg = Checkpoint.newBuilder()
                        .setRunId(request.runId())
                        .setWindowId(windowId)
                        .build();
                for (int p = 0; p < workerCount; p++) {
                    workers.get(p).sendCheckpoint(ckptMsg);
                }
                awaitFuture(ckptLatch, request.windowTimeoutMs(),
                        "Timed out waiting for CheckpointAck on windowId=" + windowId);

                checkpointStore.saveCoordinatorCheckpoint(
                        request.runId(),
                        windowId,
                        new CoordinatorCheckpoint(
                                request.runId(),
                                windowId,
                                attemptId,
                                savedNextTStart,
                                savedNextLocalTimes,
                                savedInboundBuffers
                        )
                );
                checkpointStore.commitGlobalMarker(new GlobalCheckpointMarker(
                        request.runId(),
                        windowId,
                        attemptId,
                        workerCount,
                        System.currentTimeMillis()
                ));
                synchronized (lock) {
                    checkpointsCommitted++;
                    lastCheckpointWindowId = windowId;
                }
                emitProgress(windowId, tEnd, eventsInWindow, barrierWaitNs, sessionStartNs);
                checkpointStore.pruneOlderThan(request.runId(), windowId);
                if (metrics != null) {
                    metrics.recordCheckpoint(System.nanoTime() - ckptStartNs);
                }
            }

            windowId++;
        }

        CompletableFuture<Void> summaryWait;
        synchronized (lock) {
            if (terminated) {
                throw new IllegalStateException("Run aborted before shutdown");
            }
            this.summariesLatch = new CompletableFuture<>();
            summaryWait = this.summariesLatch;
        }

        Shutdown shutdown = Shutdown.newBuilder()
                .setRunId(request.runId())
                .setReason("COMPLETED")
                .build();
        for (int p = 0; p < workerCount; p++) {
            workers.get(p).sendShutdown(shutdown);
        }

        awaitFuture(summaryWait, request.windowTimeoutMs(),
                "Timed out waiting for PartitionSummary on runId=" + request.runId());

        List<PartitionSummaryData> summaries;
        synchronized (lock) {
            summaries = Arrays.asList(partitionSummaries);
        }
        SimulationStats stats = PartitionSummaryData.aggregate(
                scenario, summaries, config.captureFullEventLog());
        resultFuture.complete(stats);
        return stats;
    }

    /**
     * Handles an incoming {@link WindowDone} chunk from a worker, enforcing chunk-completeness
     * and duplicate/stale frame protection.
     */
    public void onWindowDone(WindowDone msg) {
        if (!Objects.equals(request.runId(), msg.getRunId())) {
            synchronized (lock) {
                staleFramesIgnored++;
            }
            return;
        }
        int p = msg.getPartitionId();
        if (p < 0 || p >= workerCount) {
            return;
        }

        synchronized (lock) {
            if (terminated || currentWindowLatch == null) {
                staleFramesIgnored++;
                return;
            }
            if (msg.getWindowId() != activeWindowId || msg.getAttemptId() != activeAttemptId) {
                if (msg.getWindowId() < activeWindowId) {
                    duplicateFramesIgnored++;
                } else {
                    staleFramesIgnored++;
                }
                return;
            }

            PartitionAccumulator acc = windowAccumulators[p];
            if (acc.completed) {
                duplicateFramesIgnored++;
                return;
            }
            int chunkIdx = msg.getChunkIndex();
            if (chunkIdx < 0 || !acc.seenChunks.add(chunkIdx)) {
                duplicateFramesIgnored++;
                return;
            }

            for (EventProto ep : msg.getOutgoingEventsList()) {
                acc.outgoingEvents.add(ProtoCodec.fromProto(ep));
            }
            if (msg.getIsLastChunk()) {
                acc.lastChunkIndex = chunkIdx;
                acc.hasNextLocalEvent = msg.getHasNextLocalEvent();
                acc.nextLocalEventTimeUs = msg.getNextLocalEventTimeUs();
                acc.eventsProcessedInWindow = msg.getEventsProcessedInWindow();
            }

            if (acc.lastChunkIndex >= 0 && acc.seenChunks.size() == acc.lastChunkIndex + 1) {
                acc.completed = true;
                boolean allDone = true;
                for (PartitionAccumulator pa : windowAccumulators) {
                    if (!pa.completed) {
                        allDone = false;
                        break;
                    }
                }
                if (allDone) {
                    currentWindowLatch.complete(null);
                }
            }
        }
    }

    public void onCheckpointAck(CheckpointAck msg) {
        if (!Objects.equals(request.runId(), msg.getRunId())) {
            return;
        }
        int p = msg.getPartitionId();
        if (p < 0 || p >= workerCount) {
            return;
        }
        synchronized (lock) {
            if (terminated || checkpointLatch == null || msg.getWindowId() != checkpointWindowId) {
                return;
            }
            if (!msg.getSuccess()) {
                checkpointLatch.completeExceptionally(new IllegalStateException(
                        "Checkpoint failed on partition " + p + ": " + msg.getErrorMessage()));
                return;
            }
            checkpointAcks[p] = true;
            for (boolean ack : checkpointAcks) {
                if (!ack) {
                    return;
                }
            }
            checkpointLatch.complete(null);
        }
    }

    public void onRestoreAck(RestoreAck msg) {
        if (!Objects.equals(request.runId(), msg.getRunId())) {
            return;
        }
        if (restoredCheckpoint == null
                || msg.getWindowId() != restoredCheckpoint.windowId()
                || msg.getAttemptId() != activeAttemptId) {
            return;
        }
        int p = msg.getPartitionId();
        if (p < 0 || p >= workerCount) {
            return;
        }
        synchronized (lock) {
            if (terminated || restoreLatch == null) {
                return;
            }
            if (!msg.getSuccess()) {
                restoreLatch.completeExceptionally(new IllegalStateException(
                        "Restore failed on partition " + p + ": " + msg.getErrorMessage()));
                return;
            }
            restoreAcks[p] = true;
            for (boolean ack : restoreAcks) {
                if (!ack) {
                    return;
                }
            }
            restoreLatch.complete(null);
        }
    }

    public void onPartitionSummary(PartitionSummary msg) {
        if (!Objects.equals(request.runId(), msg.getRunId())) {
            return;
        }
        int p = msg.getPartitionId();
        if (p < 0 || p >= workerCount) {
            return;
        }
        synchronized (lock) {
            if (terminated || partitionSummaries[p] != null) {
                return;
            }
            partitionSummaries[p] = ProtoCodec.fromProto(msg);
            summariesReceived++;
            if (summariesLatch != null && summariesReceived == workerCount) {
                summariesLatch.complete(null);
            }
        }
    }

    public void fail(Throwable cause) {
        synchronized (lock) {
            if (terminated) {
                return;
            }
            terminated = true;
            if (currentWindowLatch != null) {
                currentWindowLatch.completeExceptionally(cause);
            }
            if (checkpointLatch != null) {
                checkpointLatch.completeExceptionally(cause);
            }
            if (restoreLatch != null) {
                restoreLatch.completeExceptionally(cause);
            }
            if (summariesLatch != null) {
                summariesLatch.completeExceptionally(cause);
            }
        }
        resultFuture.completeExceptionally(cause);
    }

    private void emitProgress(
            long windowId,
            long tSimUs,
            long eventsInWindow,
            long barrierWaitNs,
            long sessionStartNs) {
        long windowsDone;
        long totalEvents;
        long ckpts;
        long lastCkpt;
        synchronized (lock) {
            windowsDone = totalWindowsExecuted;
            totalEvents = totalEventsProcessedInSession;
            ckpts = checkpointsCommitted;
            lastCkpt = lastCheckpointWindowId;
        }
        double elapsedSec = Math.max(1e-6, (System.nanoTime() - sessionStartNs) / 1_000_000_000.0);
        ProgressSnapshot snapshot = new ProgressSnapshot(
                request.runId(),
                activeAttemptId,
                windowId,
                tSimUs,
                eventsInWindow,
                totalEvents,
                windowsDone,
                ckpts,
                lastCkpt,
                barrierWaitNs / 1_000_000.0,
                totalEvents / elapsedSec,
                System.currentTimeMillis()
        );
        this.latestProgress = snapshot;
        ProgressListener listener = this.progressListener;
        if (listener != null) {
            try {
                listener.onProgress(snapshot);
            } catch (RuntimeException ignored) {
                // Listeners must not break deterministic barrier execution
            }
        }
    }

    private void sendChunkedWindowStart(
            int partitionId,
            long windowId,
            long attemptId,
            long tStart,
            long tEnd,
            List<RemoteEvent> inbound) {

        List<List<RemoteEvent>> chunks = ProtoCodec.chunkList(inbound, ProtoCodec.DEFAULT_CHUNK_SIZE);
        for (int i = 0; i < chunks.size(); i++) {
            boolean isLast = (i == chunks.size() - 1);
            WindowStart.Builder builder = WindowStart.newBuilder()
                    .setRunId(request.runId())
                    .setWindowId(windowId)
                    .setAttemptId(attemptId)
                    .setTStartUs(tStart)
                    .setTEndUs(tEnd)
                    .setChunkIndex(i)
                    .setIsLastChunk(isLast);
            for (RemoteEvent ev : chunks.get(i)) {
                builder.addInboundEvents(ProtoCodec.toProto(ev));
            }
            workers.get(partitionId).sendWindowStart(builder.build());
        }
    }

    private long computeGlobalLowerBound() {
        long min = Long.MAX_VALUE;
        for (int p = 0; p < workerCount; p++) {
            if (nextLocalTimes[p] < min) {
                min = nextLocalTimes[p];
            }
            for (RemoteEvent buffered : inboundBuffers.get(p)) {
                if (buffered.event().timestampUs() < min) {
                    min = buffered.event().timestampUs();
                }
            }
        }
        return min;
    }

    private int destinationPartition(long targetEntityId) {
        if (targetEntityId == PartitionRouter.BROKER_ENTITY_ID) {
            return PartitionRouter.partitionForBroker();
        }
        return PartitionRouter.partitionForHost(targetEntityId, workerCount);
    }

    private static long computeInitialStartTime(ScenarioSpec scenario) {
        long min = Long.MAX_VALUE;
        for (ScenarioSpec.VmInit v : scenario.vms()) {
            min = Math.min(min, v.submitAtUs());
        }
        for (ScenarioSpec.CloudletInit c : scenario.cloudlets()) {
            min = Math.min(min, c.submitAtUs());
        }
        return min;
    }

    private static List<List<RemoteEvent>> emptyPartitionLists(int count) {
        List<List<RemoteEvent>> lists = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            lists.add(new ArrayList<>());
        }
        return lists;
    }

    private static List<List<RemoteEvent>> copyBuffers(List<List<RemoteEvent>> source) {
        List<List<RemoteEvent>> copy = new ArrayList<>(source.size());
        for (List<RemoteEvent> list : source) {
            copy.add(new ArrayList<>(list));
        }
        return copy;
    }

    private static void awaitFuture(CompletableFuture<Void> future, long timeoutMs, String message)
            throws Exception {
        try {
            future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException ex) {
            throw new TimeoutException(message);
        } catch (java.util.concurrent.ExecutionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof Exception e) {
                throw e;
            }
            throw new IllegalStateException(cause);
        }
    }

    private static final class PartitionAccumulator {
        final Set<Integer> seenChunks = new HashSet<>();
        final List<RemoteEvent> outgoingEvents = new ArrayList<>();
        int lastChunkIndex = -1;
        boolean hasNextLocalEvent;
        long nextLocalEventTimeUs = Long.MAX_VALUE;
        long eventsProcessedInWindow;
        boolean completed;
    }
}
