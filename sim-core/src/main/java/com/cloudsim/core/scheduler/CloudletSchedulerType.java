package com.cloudsim.core.scheduler;

/**
 * Built-in Cloudlet scheduler identifiers.
 */
public enum CloudletSchedulerType {
    FIRST_FIT,
    ROUND_ROBIN;

    public CloudletScheduler create() {
        return switch (this) {
            case FIRST_FIT -> new FirstFitCloudletScheduler();
            case ROUND_ROBIN -> new RoundRobinCloudletScheduler();
        };
    }
}
