package com.cloudsim.coordinator;

import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.RestorePartition;
import com.cloudsim.proto.v1.Shutdown;
import com.cloudsim.proto.v1.WindowStart;

/**
 * Transport abstraction for coordinator-to-worker messages (gRPC stream or test fake).
 */
public interface WorkerChannel {

    String workerPodId();

    void sendAssignPartition(AssignPartition msg);

    void sendWindowStart(WindowStart msg);

    void sendCheckpoint(Checkpoint msg);

    default void sendRestorePartition(RestorePartition msg) {
        throw new UnsupportedOperationException("sendRestorePartition is not supported by " + getClass().getSimpleName());
    }

    void sendShutdown(Shutdown msg);
}
