package com.cloudsim.core.scheduler;

import java.util.List;
import java.util.Optional;

/**
 * Selects the first running VM in deterministic VM ID order with enough PEs/cores.
 */
public final class FirstFitCloudletScheduler implements CloudletScheduler {

    @Override
    public Optional<VmView> selectVm(int requiredPes, List<VmView> runningVms) {
        for (VmView vm : runningVms) {
            if (vm.cores() >= requiredPes) {
                return Optional.of(vm);
            }
        }
        return Optional.empty();
    }
}
