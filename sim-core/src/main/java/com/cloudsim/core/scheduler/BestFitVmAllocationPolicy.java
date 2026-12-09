package com.cloudsim.core.scheduler;

import com.cloudsim.core.model.ResourceCapacity;

import java.util.Collection;
import java.util.Optional;

/**
 * Selects the eligible host with minimum leftover MIPS capacity (ties broken by lowest host ID).
 */
public final class BestFitVmAllocationPolicy implements VmAllocationPolicy {

    @Override
    public Optional<HostView> selectHost(ResourceCapacity requested, Collection<HostView> candidates) {
        HostView best = null;
        long bestSlack = Long.MAX_VALUE;
        for (HostView candidate : candidates) {
            if (!candidate.availableCapacity().fits(requested)) {
                continue;
            }
            long slack = candidate.availableCapacity().mips() - requested.mips();
            if (best == null || slack < bestSlack
                    || (slack == bestSlack && candidate.hostId() < best.hostId())) {
                best = candidate;
                bestSlack = slack;
            }
        }
        return Optional.ofNullable(best);
    }
}
