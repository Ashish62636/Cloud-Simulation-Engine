package com.cloudsim.coordinator;

import com.cloudsim.core.engine.SimulationStats;

import java.util.List;
import java.util.Optional;

/**
 * Durable backing store for the coordinator run queue, active run state, and results.
 */
public interface RunQueueStore extends AutoCloseable {

    void enqueuePending(RunRequest request);

    Optional<RunRequest> peekPending();

    Optional<RunRequest> pollPending();

    List<RunRequest> listPending();

    void recordRejected(RunRequest request, String reason);

    void updateStatus(
            String runId,
            RunStatus status,
            int recoveryAttempts,
            String errorMessage,
            SimulationStats result);

    Optional<RunRecord> findRun(String runId);

    List<RunRecord> listAllRuns();

    List<RunRecord> listIncompleteActiveRuns();

    int pendingRunCount();

    int pendingWorkersNeeded();

    @Override
    default void close() {
    }
}
