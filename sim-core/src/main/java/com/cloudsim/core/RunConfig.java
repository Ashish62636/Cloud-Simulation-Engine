package com.cloudsim.core;

/**
 * Immutable per-run configuration parameters.
 */
public record RunConfig(
        long runSeed,
        int workerCount,
        long networkLatencyTicks,
        boolean captureFullEventLog
) {

    public RunConfig {
        if (workerCount < 1) {
            throw new IllegalArgumentException("workerCount must be >= 1, got " + workerCount);
        }
        if (networkLatencyTicks < 1L) {
            throw new IllegalArgumentException(
                    "networkLatencyTicks must be >= 1 tick to preserve non-zero lookahead, got "
                            + networkLatencyTicks);
        }
    }

    public static RunConfig singleNode(long runSeed) {
        return new RunConfig(runSeed, 1, SimUnits.DEFAULT_NETWORK_LATENCY_TICKS, false);
    }

    public static RunConfig of(long runSeed, int workerCount, long networkLatencyTicks) {
        return new RunConfig(runSeed, workerCount, networkLatencyTicks, false);
    }
}
