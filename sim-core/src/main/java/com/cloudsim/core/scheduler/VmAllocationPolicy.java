package com.cloudsim.core.scheduler;

import com.cloudsim.core.model.ResourceCapacity;

import java.util.Collection;
import java.util.Optional;

/**
 * SPI for selecting a physical {@link com.cloudsim.core.model.Host} for a VM placement request.
 */
public interface VmAllocationPolicy {

    Optional<HostView> selectHost(ResourceCapacity requested, Collection<HostView> candidates);

    /**
     * Read-only host capacity snapshot exposed to placement policies.
     */
    record HostView(long hostId, ResourceCapacity availableCapacity) {
    }
}
