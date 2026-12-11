package com.cloudsim.coordinator;

import com.cloudsim.core.RunConfig;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;

import java.util.Objects;

/**
 * Submitted simulation run specification for the coordinator.
 */
public record RunRequest(
        String runId,
        RunConfig config,
        ScenarioSpec scenario,
        VmAllocationPolicyType vmPolicy,
        CloudletSchedulerType cloudletScheduler,
        long windowTimeoutMs
) {

    public static final long DEFAULT_WINDOW_TIMEOUT_MS = 30_000L;

    public RunRequest {
        if (runId == null || runId.isBlank()) {
            throw new IllegalArgumentException("runId must not be blank");
        }
        Objects.requireNonNull(config, "config must not be null");
        Objects.requireNonNull(scenario, "scenario must not be null");
        Objects.requireNonNull(vmPolicy, "vmPolicy must not be null");
        Objects.requireNonNull(cloudletScheduler, "cloudletScheduler must not be null");
        if (windowTimeoutMs <= 0L) {
            throw new IllegalArgumentException("windowTimeoutMs must be > 0");
        }
    }

    public static RunRequest of(
            String runId,
            RunConfig config,
            ScenarioSpec scenario,
            VmAllocationPolicyType vmPolicy,
            CloudletSchedulerType cloudletScheduler) {
        return new RunRequest(
                runId,
                config,
                scenario,
                vmPolicy,
                cloudletScheduler,
                DEFAULT_WINDOW_TIMEOUT_MS
        );
    }
}
