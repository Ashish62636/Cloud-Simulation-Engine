package com.cloudsim.core.engine;

import com.cloudsim.core.SimulationSignature;

/**
 * Aggregate metrics and deterministic verification signature produced by a simulation run.
 */
public record SimulationStats(
        long makespanUs,
        long totalEventsProcessed,
        long lazyCancelledEvents,
        int requestedVms,
        int placedVms,
        int rejectedVms,
        int submittedCloudlets,
        int completedCloudlets,
        double averageWaitTimeUs,
        double cpuUtilization,
        SimulationSignature signature
) {
}
