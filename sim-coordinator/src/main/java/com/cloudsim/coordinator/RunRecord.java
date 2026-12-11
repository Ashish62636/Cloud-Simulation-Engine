package com.cloudsim.coordinator;

import com.cloudsim.core.engine.SimulationStats;

/**
 * Persisted state record for a simulation run.
 */
public record RunRecord(
        RunRequest request,
        RunStatus status,
        int recoveryAttempts,
        String errorMessage,
        SimulationStats result,
        long updatedAtEpochMs
) {
}
