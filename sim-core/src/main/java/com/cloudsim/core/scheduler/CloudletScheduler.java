package com.cloudsim.core.scheduler;

import java.util.List;
import java.util.Optional;

/**
 * SPI for mapping an incoming Cloudlet to an eligible running VM.
 */
public interface CloudletScheduler {

    Optional<VmView> selectVm(int requiredPes, List<VmView> runningVms);

    /**
     * Read-only running VM snapshot exposed to Cloudlet schedulers.
     */
    record VmView(long vmId, long hostId, int cores, long mips) {
    }
}
