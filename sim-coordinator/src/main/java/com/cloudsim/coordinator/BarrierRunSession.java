package com.cloudsim.coordinator;

import com.cloudsim.core.PartitionRouter;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.partition.PartitionSummaryData;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.EventProto;
import com.cloudsim.proto.v1.PartitionSummary;
import com.cloudsim.proto.v1.ProtoCodec;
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
 * Barrier-window synchronization state machine for a single active simulation run across
 * {@code N} assigned {@link WorkerChannel}s.
 *
 * <p>Enforces chunk reassembly, duplicate {@code WindowDone} idempotency, stale-attempt
 * rejection, deterministic cross-partition sorting, and {@code tStart} global lower bounds.
 */
public final class BarrierRunSession {

    private final RunRequest request;
    private final List<WorkerChannel> workers;
    private final int workerCount;
    private final CompletableFuture<SimulationStats> resultFuture = new CompletableFuture<>();

    private final Object lock = new Object();
    private long activeWindowId = -1L;
    private long activeAttemptId = 1L;
    private long[] nextLocalTimes;
    private List<List<RemoteEvent>> inboundBuffers;

    private PartitionAccumulator[] windowAccumulators;
    private CompletableFuture<Void> currentWindowLatch;

    private final PartitionSummaryData[] partitionSummaries;
    private int summariesReceived;
    private CompletableFuture<Void> summariesLatch;

    private long totalWindowsExecuted;
    private long duplicateFramesIgnored;
    private long staleFramesIgnored;
    private boolean terminated;

    public BarrierRunSession(RunRequest request, List<WorkerChannel> workers) {
        this.request = Objects.requireNonNull(request, "request must not be null");
        this.workers = List.copyOf(Objects.requireNonNull(workers, "workers must not be null"));
        this.workerCount = request.config().workerCount();
        if (this.workers.size() != workerCount) {
            throw new IllegalArgumentException(
                    "Expected " + workerCount + " workers, got " + this.workers.size());
        }
        this.nextLocalTimes = new long[workerCount];
        Arrays.fill(this.nextLocalTimes, Long.MAX_VALUE);
        this.inboundBuffers = emptyPartitionLists(workerCount);
        this.partitionSummaries = new PartitionSummaryData[workerCount];
    }

    public String runId() {
        return request.runId();
    }

    public CompletableFuture<SimulationStats> resultFuture() {
        return resultFuture;
    }

    public long totalWindowsExecuted() {
        synchronized (lock) {
            return totalWindowsExecuted;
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
     * Executes the full distributed simulation from partition assignment through barrier windows
     * and summary aggregation.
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

        // Partition 0 (Broker) holds initial VM_CREATE and CLOUDLET_SUBMIT events.
        long nextTStart = computeInitialStartTime(scenario);
        long lookahead = config.networkLatencyTicks();
        long windowId = 0L;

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

            for (int p = 0; p < workerCount; p++) {
                List<RemoteEvent> inbound = dispatchBuffers.get(p);
                Collections.sort(inbound);
                sendChunkedWindowStart(p, windowId, attemptId, nextTStart, tEnd, inbound);
            }

            awaitFuture(windowLatch, request.windowTimeoutMs(),
                    "Timed out waiting for WindowDone on windowId=" + windowId);

            synchronized (lock) {
                totalWindowsExecuted++;
                for (int p = 0; p < workerCount; p++) {
                    PartitionAccumulator acc = windowAccumulators[p];
                    nextLocalTimes[p] = acc.hasNextLocalEvent ? acc.nextLocalEventTimeUs : Long.MAX_VALUE;
                    for (RemoteEvent out : acc.outgoingEvents) {
                        int dest = destinationPartition(out.event().targetEntityId());
                        inboundBuffers.get(dest).add(out);
                    }
                }
                nextTStart = computeGlobalLowerBound();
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
            if (summariesLatch != null) {
                summariesLatch.completeExceptionally(cause);
            }
        }
        resultFuture.completeExceptionally(cause);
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
        boolean completed;
    }
}
