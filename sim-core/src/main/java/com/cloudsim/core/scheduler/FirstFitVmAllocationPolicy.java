package com.cloudsim.core.scheduler;

import com.cloudsim.core.model.ResourceCapacity;

import java.util.Collection;
import java.util.Optional;

/**
 * Selects the first host in deterministic ID order whose available capacity fits the VM.
 */
public final class FirstFitVmAllocationPolicy implements VmAllocationPolicy {

    @Override
    public Optional<HostView> selectHost(ResourceCapacity requested, Collection<HostView> candidates) {
        for (HostView candidate : candidates) {
            if (candidate.availableCapacity().fits(requested)) {
                return Optional.of(candidate);
            }
        }
        return Optional.empty();
    }
}
