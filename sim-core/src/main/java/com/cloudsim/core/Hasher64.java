package com.cloudsim.core;

/**
 * Deterministic SplitMix64 mixing utilities for RNG seed derivation, event hashing, and state hashing.
 */
public final class Hasher64 {

    private static final long GOLDEN_GAMMA = 0x9E3779B97F4A7C15L;

    private Hasher64() {
    }

    public static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    public static long combine(long seed, long value) {
        return mix64(seed + GOLDEN_GAMMA + mix64(value));
    }

    public static long entitySeed(long runSeed, long entityId) {
        return combine(mix64(runSeed), entityId);
    }

    public static long hashEvent(Event event) {
        long h = mix64(event.timestampUs());
        h = combine(h, event.sourceEntityId());
        h = combine(h, event.perEntitySeq());
        h = combine(h, event.type().ordinal());
        h = combine(h, event.targetEntityId());
        h = combine(h, event.payloadId());
        h = combine(h, event.payloadValue());
        return h;
    }
}
