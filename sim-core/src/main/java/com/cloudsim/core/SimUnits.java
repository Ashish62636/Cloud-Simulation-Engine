package com.cloudsim.core;

import java.math.BigInteger;

/**
 * Simulation time units, latency defaults, and overflow-safe integer rounding rules.
 *
 * <p>All simulation timestamps and durations are expressed in integer microsecond ticks
 * ({@code 1_000_000L} ticks = 1 simulated second).
 */
public final class SimUnits {

    public static final long TICKS_PER_SECOND = 1_000_000L;
    public static final long DEFAULT_NETWORK_LATENCY_TICKS = 10_000L;

    private static final BigInteger BIG_TICKS_PER_SECOND = BigInteger.valueOf(TICKS_PER_SECOND);

    private SimUnits() {
    }

    /**
     * Computes execution duration in microsecond ticks as
     * {@code ceil(remainingMi * 1_000_000 / mips)} using overflow-safe integer math.
     */
    public static long computeExecutionTicks(long remainingMi, long mips) {
        if (remainingMi < 0) {
            throw new IllegalArgumentException("remainingMi must be >= 0, got " + remainingMi);
        }
        if (mips <= 0) {
            throw new IllegalArgumentException("mips must be > 0, got " + mips);
        }
        if (remainingMi == 0) {
            return 0L;
        }
        try {
            long microMi = Math.multiplyExact(remainingMi, TICKS_PER_SECOND);
            return Math.ceilDiv(microMi, mips);
        } catch (ArithmeticException overflow) {
            BigInteger numerator = BigInteger.valueOf(remainingMi).multiply(BIG_TICKS_PER_SECOND);
            BigInteger divisor = BigInteger.valueOf(mips);
            BigInteger[] qr = numerator.divideAndRemainder(divisor);
            BigInteger result = qr[1].signum() == 0 ? qr[0] : qr[0].add(BigInteger.ONE);
            return result.longValueExact();
        }
    }

    /**
     * Computes ceiling division {@code ceil(remainingMicroMi / mips)} when work is already scaled
     * by {@link #TICKS_PER_SECOND}.
     */
    public static long computeExecutionTicksFromMicroMi(long remainingMicroMi, long mips) {
        if (remainingMicroMi < 0) {
            throw new IllegalArgumentException("remainingMicroMi must be >= 0, got " + remainingMicroMi);
        }
        if (mips <= 0) {
            throw new IllegalArgumentException("mips must be > 0, got " + mips);
        }
        if (remainingMicroMi == 0) {
            return 0L;
        }
        return Math.ceilDiv(remainingMicroMi, mips);
    }

    /**
     * Converts integer MI to micro-MI ({@code mi * TICKS_PER_SECOND}) with overflow detection.
     */
    public static long toMicroMi(long mi) {
        if (mi < 0) {
            throw new IllegalArgumentException("mi must be >= 0, got " + mi);
        }
        return Math.multiplyExact(mi, TICKS_PER_SECOND);
    }
}
