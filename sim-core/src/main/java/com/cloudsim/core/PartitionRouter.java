package com.cloudsim.core;

/**
 * Deterministic partition mapping separating {@code N = 1} (single partition) from {@code N >= 2}
 * (dedicated Broker partition 0 + sorted round-robin host partitions {@code 1..N-1}).
 */
public final class PartitionRouter {

    public static final long BROKER_ENTITY_ID = 0L;

    private PartitionRouter() {
    }

    public static int partitionForBroker() {
        return 0;
    }

    /**
     * Maps a 1-based logical host entity ID to a worker partition.
     */
    public static int partitionForHost(long hostEntityId, int workerCount) {
        if (hostEntityId < 1L) {
            throw new IllegalArgumentException("hostEntityId must be >= 1, got " + hostEntityId);
        }
        if (workerCount < 1) {
            throw new IllegalArgumentException("workerCount must be >= 1, got " + workerCount);
        }
        if (workerCount == 1) {
            return 0;
        }
        int numHostPartitions = workerCount - 1;
        return 1 + (int) ((hostEntityId - 1L) % numHostPartitions);
    }
}
