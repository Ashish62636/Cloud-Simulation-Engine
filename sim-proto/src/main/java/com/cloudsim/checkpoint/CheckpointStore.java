package com.cloudsim.checkpoint;

import com.cloudsim.core.partition.PartitionSnapshot;

import java.io.IOException;
import java.util.Optional;

/**
 * Storage contract for window-versioned atomic worker snapshots, coordinator inbound buffers,
 * and final global commit markers.
 */
public interface CheckpointStore {

    void saveWorkerSnapshot(String runId, int partitionId, long windowId, PartitionSnapshot snapshot)
            throws IOException;

    PartitionSnapshot loadWorkerSnapshot(String runId, int partitionId, long windowId)
            throws IOException;

    void saveCoordinatorCheckpoint(String runId, long windowId, CoordinatorCheckpoint checkpoint)
            throws IOException;

    CoordinatorCheckpoint loadCoordinatorCheckpoint(String runId, long windowId)
            throws IOException;

    void commitGlobalMarker(GlobalCheckpointMarker marker) throws IOException;

    Optional<GlobalCheckpointMarker> findLatestCommittedMarker(String runId) throws IOException;

    void pruneOlderThan(String runId, long committedWindowId) throws IOException;
}
