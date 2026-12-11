package com.cloudsim.worker;

import com.cloudsim.core.RunConfig;
import com.cloudsim.core.partition.PartitionExecutor;
import com.cloudsim.core.partition.PartitionExecutor.WindowStepResult;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.CheckpointAck;
import com.cloudsim.proto.v1.EventProto;
import com.cloudsim.proto.v1.PartitionSummary;
import com.cloudsim.proto.v1.ProtoCodec;
import com.cloudsim.proto.v1.Shutdown;
import com.cloudsim.proto.v1.WindowDone;
import com.cloudsim.proto.v1.WindowStart;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Stateful protocol handler for one worker's active partition execution, chunk reassembly,
 * and idempotent duplicate-window handling.
 */
public final class PartitionWorkerSession {

    private String currentRunId;
    private int currentPartitionId = -1;
    private PartitionExecutor executor;

    private final List<RemoteEvent> pendingInbound = new ArrayList<>();
    private long bufferingWindowId = -1L;
    private long bufferingAttemptId = -1L;

    private long lastCompletedWindowId = -1L;
    private long lastCompletedAttemptId = -1L;
    private List<WindowDone> cachedLastWindowDone = List.of();

    public boolean isBusy() {
        return executor != null;
    }

    public String currentRunId() {
        return currentRunId;
    }

    public int currentPartitionId() {
        return currentPartitionId;
    }

    public void onAssignPartition(AssignPartition msg) {
        Objects.requireNonNull(msg, "AssignPartition must not be null");
        RunConfig config = ProtoCodec.runConfigFromAssign(msg);
        ScenarioSpec scenario = ProtoCodec.scenarioFromAssign(msg);
        VmAllocationPolicyType vmPolicy = VmAllocationPolicyType.valueOf(msg.getVmAllocationPolicy());
        CloudletSchedulerType cloudletScheduler =
                CloudletSchedulerType.valueOf(msg.getCloudletScheduler());

        this.currentRunId = msg.getRunId();
        this.currentPartitionId = msg.getPartitionId();
        this.executor = new PartitionExecutor(
                config,
                msg.getPartitionId(),
                scenario,
                vmPolicy.create(),
                cloudletScheduler.create()
        );
        this.pendingInbound.clear();
        this.bufferingWindowId = -1L;
        this.bufferingAttemptId = -1L;
        this.lastCompletedWindowId = -1L;
        this.lastCompletedAttemptId = -1L;
        this.cachedLastWindowDone = List.of();
    }

    /**
     * Processes one {@link WindowStart} frame and returns chunked {@link WindowDone} frames once
     * the final chunk of the window has arrived.
     */
    public List<WindowDone> onWindowStart(WindowStart msg) {
        if (executor == null || !Objects.equals(currentRunId, msg.getRunId())) {
            throw new IllegalStateException(
                    "Received WindowStart for unknown runId=" + msg.getRunId()
                            + ", active=" + currentRunId);
        }

        long windowId = msg.getWindowId();
        long attemptId = msg.getAttemptId();

        // Idempotent replay of the most recently completed window+attempt
        if (windowId == lastCompletedWindowId && attemptId == lastCompletedAttemptId) {
            return msg.getIsLastChunk() ? cachedLastWindowDone : List.of();
        }
        if (windowId < lastCompletedWindowId
                || (windowId == lastCompletedWindowId && attemptId < lastCompletedAttemptId)) {
            return List.of();
        }

        if (bufferingWindowId != windowId || bufferingAttemptId != attemptId) {
            pendingInbound.clear();
            bufferingWindowId = windowId;
            bufferingAttemptId = attemptId;
        }

        for (EventProto ep : msg.getInboundEventsList()) {
            pendingInbound.add(ProtoCodec.fromProto(ep));
        }

        if (!msg.getIsLastChunk()) {
            return List.of();
        }

        Collections.sort(pendingInbound);
        WindowStepResult result = executor.executeWindow(msg.getTEndUs(), pendingInbound);
        pendingInbound.clear();
        bufferingWindowId = -1L;
        bufferingAttemptId = -1L;

        List<List<RemoteEvent>> chunks = ProtoCodec.chunkList(
                result.outgoingRemoteEvents(), ProtoCodec.DEFAULT_CHUNK_SIZE);
        List<WindowDone> frames = new ArrayList<>(chunks.size());

        for (int i = 0; i < chunks.size(); i++) {
            boolean isLast = (i == chunks.size() - 1);
            WindowDone.Builder builder = WindowDone.newBuilder()
                    .setRunId(currentRunId)
                    .setPartitionId(currentPartitionId)
                    .setWindowId(windowId)
                    .setAttemptId(attemptId)
                    .setHasNextLocalEvent(result.hasNextLocalEvent())
                    .setNextLocalEventTimeUs(result.nextLocalEventTimeUs())
                    .setChunkIndex(i)
                    .setIsLastChunk(isLast)
                    .setEventsProcessedInWindow(isLast ? result.eventsProcessedInWindow() : 0L)
                    .setLazyCancelledInWindow(isLast ? result.lazyCancelledInWindow() : 0L);

            for (RemoteEvent out : chunks.get(i)) {
                builder.addOutgoingEvents(ProtoCodec.toProto(out));
            }
            frames.add(builder.build());
        }

        this.lastCompletedWindowId = windowId;
        this.lastCompletedAttemptId = attemptId;
        this.cachedLastWindowDone = List.copyOf(frames);
        return frames;
    }

    public CheckpointAck onCheckpoint(Checkpoint msg) {
        return CheckpointAck.newBuilder()
                .setRunId(msg.getRunId())
                .setPartitionId(currentPartitionId)
                .setWindowId(msg.getWindowId())
                .setSuccess(true)
                .build();
    }

    public PartitionSummary onShutdown(Shutdown msg) {
        if (executor == null || !Objects.equals(currentRunId, msg.getRunId())) {
            throw new IllegalStateException("Shutdown for non-active runId=" + msg.getRunId());
        }
        PartitionSummary summary = ProtoCodec.toProto(executor.buildSummary(), currentRunId);
        this.executor = null;
        this.currentRunId = null;
        this.currentPartitionId = -1;
        this.pendingInbound.clear();
        this.cachedLastWindowDone = List.of();
        return summary;
    }
}
