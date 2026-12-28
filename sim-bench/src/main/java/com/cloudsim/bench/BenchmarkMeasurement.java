package com.cloudsim.bench;

import com.cloudsim.core.SimulationSignature;

/**
 * Captured performance, barrier-overhead, and determinism signature metrics for one benchmark run.
 */
public record BenchmarkMeasurement(
        String label,
        WorkloadTier tier,
        String mode,
        int workerCount,
        long latencyUs,
        long wallMs,
        long eventsProcessed,
        long windowsCompleted,
        double eventsPerWindow,
        double barrierWaitMs,
        double barrierOverheadPercent,
        double throughputEventsPerSec,
        double speedupVsSingleNode,
        double parallelEfficiency,
        String signatureDigest,
        boolean matchesSingleNodeBaseline
) {

    public static String compactDigest(SimulationSignature sig) {
        return sig.eventCount()
                + ":" + sig.eventHashXor()
                + ":" + sig.eventHashSum()
                + ":" + sig.entityCount()
                + ":" + sig.stateHashXor()
                + ":" + sig.stateHashSum();
    }
}
