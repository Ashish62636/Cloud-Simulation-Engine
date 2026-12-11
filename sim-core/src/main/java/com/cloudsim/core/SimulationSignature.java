package com.cloudsim.core;

/**
 * Order-sensitive verification signature combining commutative event-set accumulators,
 * commutative final-state digests, and an optional sort-merged full-log SHA-256 hex digest.
 */
public record SimulationSignature(
        long eventCount,
        long eventHashXor,
        long eventHashSum,
        long entityCount,
        long stateHashXor,
        long stateHashSum,
        String debugFullLogSha256
) {

    /**
     * Checks equivalence of distributed and single-node runs across all partition-independent digests.
     */
    public boolean matchesCoreDigests(SimulationSignature other) {
        return this.eventCount == other.eventCount
                && this.eventHashXor == other.eventHashXor
                && this.eventHashSum == other.eventHashSum
                && this.entityCount == other.entityCount
                && this.stateHashXor == other.stateHashXor
                && this.stateHashSum == other.stateHashSum;
    }

    /**
     * Mutable per-partition accumulator that combines commutatively across partitions.
     */
    public static final class Accumulator {
        private long eventCount;
        private long eventHashXor;
        private long eventHashSum;
        private long entityCount;
        private long stateHashXor;
        private long stateHashSum;

        public void recordEvent(Event event) {
            long h = Hasher64.hashEvent(event);
            eventCount++;
            eventHashXor ^= h;
            eventHashSum += h;
        }

        public void recordEntityStateHash(long stateHash) {
            entityCount++;
            stateHashXor ^= stateHash;
            stateHashSum += stateHash;
        }

        public void merge(Accumulator other) {
            this.eventCount += other.eventCount;
            this.eventHashXor ^= other.eventHashXor;
            this.eventHashSum += other.eventHashSum;
            this.entityCount += other.entityCount;
            this.stateHashXor ^= other.stateHashXor;
            this.stateHashSum += other.stateHashSum;
        }

        public SimulationSignature build(String debugFullLogSha256) {
            return new SimulationSignature(
                    eventCount,
                    eventHashXor,
                    eventHashSum,
                    entityCount,
                    stateHashXor,
                    stateHashSum,
                    debugFullLogSha256
            );
        }

        public long eventCount() {
            return eventCount;
        }

        public long eventHashXor() {
            return eventHashXor;
        }

        public long eventHashSum() {
            return eventHashSum;
        }

        public void restoreEventCounters(long eventCount, long eventHashXor, long eventHashSum) {
            this.eventCount = eventCount;
            this.eventHashXor = eventHashXor;
            this.eventHashSum = eventHashSum;
            this.entityCount = 0L;
            this.stateHashXor = 0L;
            this.stateHashSum = 0L;
        }
    }
}
