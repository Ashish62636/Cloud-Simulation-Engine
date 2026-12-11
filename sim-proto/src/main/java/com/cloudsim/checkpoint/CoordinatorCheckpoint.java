package com.cloudsim.checkpoint;

import com.cloudsim.core.partition.RemoteEvent;

import java.util.List;
import java.util.Objects;

/**
 * Coordinator state snapshotted at a window boundary after routing that window's
 * {@code WindowDone} batches into per-partition inbound buffers.
 */
public record CoordinatorCheckpoint(
        String runId,
        long windowId,
        long attemptId,
        long nextTStartUs,
        long[] nextLocalTimes,
        List<List<RemoteEvent>> inboundBuffers
) {

    public CoordinatorCheckpoint {
        Objects.requireNonNull(runId, "runId must not be null");
        Objects.requireNonNull(nextLocalTimes, "nextLocalTimes must not be null");
        Objects.requireNonNull(inboundBuffers, "inboundBuffers must not be null");
    }
}
