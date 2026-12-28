package com.cloudsim.bench;

import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;

/**
 * Standard workload presets targeting 16K (CI/unit smoke), 1M, 10M, and 100M simulation events.
 */
public enum WorkloadTier {

    /** Fast verification tier (~4K events) safe for local Maven tests. */
    SMOKE(1_000, 8, 16, 50_000L, 4_000L),

    /** Target ~1M discrete events with stable utilization (rho < 0.3). */
    SMALL(250_000, 16, 32, 100_000L, 1_000L),

    /** Target ~10M discrete events with stable utilization (rho < 0.3). */
    MEDIUM(2_500_000, 32, 64, 250_000L, 400L),

    /** Target ~100M discrete events with stable utilization (rho < 0.4). */
    LARGE(25_000_000, 64, 128, 500_000L, 150L);

    private final int cloudlets;
    private final int hosts;
    private final int vms;
    private final long defaultLatencyUs;
    private final long meanInterArrivalUs;

    WorkloadTier(int cloudlets, int hosts, int vms, long defaultLatencyUs, long meanInterArrivalUs) {
        this.cloudlets = cloudlets;
        this.hosts = hosts;
        this.vms = vms;
        this.defaultLatencyUs = defaultLatencyUs;
        this.meanInterArrivalUs = meanInterArrivalUs;
    }

    public int cloudlets() {
        return cloudlets;
    }

    public long defaultLatencyUs() {
        return defaultLatencyUs;
    }

    public WorkloadSpec toWorkloadSpec() {
        return new WorkloadSpec(
                hosts,
                new ResourceCapacity(16_000L, 8, 16384L, 4000L, 100_000L),
                vms,
                new ResourceCapacity(4_000L, 2, 2048L, 500L, 5000L),
                cloudlets,
                0L,
                meanInterArrivalUs,
                10L,
                50L,
                1
        );
    }
}
