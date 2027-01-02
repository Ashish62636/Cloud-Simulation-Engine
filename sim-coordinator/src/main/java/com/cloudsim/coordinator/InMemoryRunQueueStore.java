package com.cloudsim.coordinator;

import com.cloudsim.core.engine.SimulationStats;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Thread-safe in-memory {@link RunQueueStore} used when Redis is not configured (e.g. unit tests).
 */
public final class InMemoryRunQueueStore implements RunQueueStore {

    private final Deque<RunRequest> pendingQueue = new ArrayDeque<>();
    private final Map<String, RunRecord> runsById = new LinkedHashMap<>();

    @Override
    public synchronized void enqueuePending(RunRequest request) {
        pendingQueue.addLast(request);
        runsById.put(
                request.runId(),
                new RunRecord(request, RunStatus.PENDING, 0, null, null, System.currentTimeMillis()));
    }

    @Override
    public synchronized Optional<RunRequest> peekPending() {
        return Optional.ofNullable(pendingQueue.peekFirst());
    }

    @Override
    public synchronized Optional<RunRequest> pollPending() {
        return Optional.ofNullable(pendingQueue.pollFirst());
    }

    @Override
    public synchronized List<RunRequest> listPending() {
        return List.copyOf(pendingQueue);
    }

    @Override
    public synchronized void recordRejected(RunRequest request, String reason) {
        runsById.put(
                request.runId(),
                new RunRecord(request, RunStatus.REJECTED, 0, reason, null, System.currentTimeMillis()));
    }

    @Override
    public synchronized void updateStatus(
            String runId,
            RunStatus status,
            int recoveryAttempts,
            String errorMessage,
            SimulationStats result) {
        RunRecord existing = runsById.get(runId);
        if (existing == null) {
            return;
        }
        runsById.put(
                runId,
                new RunRecord(
                        existing.request(),
                        status,
                        recoveryAttempts,
                        errorMessage,
                        result != null ? result : existing.result(),
                        System.currentTimeMillis()));
    }

    @Override
    public synchronized Optional<RunRecord> findRun(String runId) {
        return Optional.ofNullable(runsById.get(runId));
    }

    @Override
    public synchronized List<RunRecord> listAllRuns() {
        List<RunRecord> list = new ArrayList<>(runsById.values());
        list.sort((a, b) -> Long.compare(b.updatedAtEpochMs(), a.updatedAtEpochMs()));
        return list;
    }

    @Override
    public synchronized List<RunRecord> listIncompleteActiveRuns() {
        List<RunRecord> active = new ArrayList<>();
        for (RunRecord r : runsById.values()) {
            if (r.status() == RunStatus.RUNNING || r.status() == RunStatus.RECOVERING) {
                active.add(r);
            }
        }
        return active;
    }

    @Override
    public synchronized int pendingRunCount() {
        return pendingQueue.size();
    }

    @Override
    public synchronized int pendingWorkersNeeded() {
        int sum = 0;
        for (RunRequest req : pendingQueue) {
            sum += req.config().workerCount();
        }
        return sum;
    }
}
