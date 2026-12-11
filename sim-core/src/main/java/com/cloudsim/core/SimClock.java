package com.cloudsim.core;

/**
 * Monotonic integer-tick simulation clock.
 */
public final class SimClock {

    private long currentTick;

    public SimClock() {
        this(0L);
    }

    public SimClock(long initialTick) {
        if (initialTick < 0L) {
            throw new IllegalArgumentException("initialTick must be >= 0, got " + initialTick);
        }
        this.currentTick = initialTick;
    }

    public long now() {
        return currentTick;
    }

    /**
     * Advances the clock to {@code targetTick}, throwing if time would move backward.
     */
    public void advanceTo(long targetTick) {
        if (targetTick < currentTick) {
            throw new IllegalStateException(
                    "Clock cannot move backward from " + currentTick + " to " + targetTick);
        }
        this.currentTick = targetTick;
    }

    /**
     * Restores clock state from a verified checkpoint snapshot.
     */
    public void restoreTick(long snapshotTick) {
        if (snapshotTick < 0L) {
            throw new IllegalArgumentException("snapshotTick must be >= 0, got " + snapshotTick);
        }
        this.currentTick = snapshotTick;
    }
}
