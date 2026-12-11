package com.cloudsim.core.scheduler;

import java.util.List;
import java.util.Optional;

/**
 * Deterministic round-robin Cloudlet-to-VM scheduler across sorted running VMs.
 */
public final class RoundRobinCloudletScheduler implements CloudletScheduler {

    private int nextIndex;

    public int nextIndex() {
        return nextIndex;
    }

    public void setNextIndex(int nextIndex) {
        this.nextIndex = nextIndex;
    }

    @Override
    public Optional<VmView> selectVm(int requiredPes, List<VmView> runningVms) {
        int size = runningVms.size();
        if (size == 0) {
            return Optional.empty();
        }
        int start = Math.floorMod(nextIndex, size);
        for (int offset = 0; offset < size; offset++) {
            int idx = (start + offset) % size;
            VmView candidate = runningVms.get(idx);
            if (candidate.cores() >= requiredPes) {
                nextIndex = (idx + 1) % size;
                return Optional.of(candidate);
            }
        }
        return Optional.empty();
    }
}
