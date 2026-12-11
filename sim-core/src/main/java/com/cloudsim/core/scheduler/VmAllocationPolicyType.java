package com.cloudsim.core.scheduler;

/**
 * Built-in VM allocation policy identifiers.
 */
public enum VmAllocationPolicyType {
    FIRST_FIT,
    BEST_FIT;

    public VmAllocationPolicy create() {
        return switch (this) {
            case FIRST_FIT -> new FirstFitVmAllocationPolicy();
            case BEST_FIT -> new BestFitVmAllocationPolicy();
        };
    }
}
