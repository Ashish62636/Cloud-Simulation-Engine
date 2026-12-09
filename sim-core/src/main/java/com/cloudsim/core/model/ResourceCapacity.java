package com.cloudsim.core.model;

/**
 * Immutable compute resource tuple with non-negative invariant checks.
 */
public record ResourceCapacity(
        long mips,
        int cores,
        long ramMb,
        long bwMbps,
        long storageMb
) {

    public ResourceCapacity {
        if (mips < 0L || cores < 0 || ramMb < 0L || bwMbps < 0L || storageMb < 0L) {
            throw new IllegalArgumentException(
                    "Resource capacities must be >= 0, got " + mips + "/" + cores + "/" + ramMb);
        }
    }

    public boolean fits(ResourceCapacity required) {
        return this.mips >= required.mips
                && this.cores >= required.cores
                && this.ramMb >= required.ramMb
                && this.bwMbps >= required.bwMbps
                && this.storageMb >= required.storageMb;
    }

    public ResourceCapacity subtract(ResourceCapacity required) {
        if (!fits(required)) {
            throw new IllegalStateException(
                    "Insufficient capacity: available=" + this + ", required=" + required);
        }
        return new ResourceCapacity(
                mips - required.mips,
                cores - required.cores,
                ramMb - required.ramMb,
                bwMbps - required.bwMbps,
                storageMb - required.storageMb
        );
    }

    public ResourceCapacity add(ResourceCapacity released) {
        return new ResourceCapacity(
                Math.addExact(mips, released.mips),
                Math.addExact(cores, released.cores),
                Math.addExact(ramMb, released.ramMb),
                Math.addExact(bwMbps, released.bwMbps),
                Math.addExact(storageMb, released.storageMb)
        );
    }
}
