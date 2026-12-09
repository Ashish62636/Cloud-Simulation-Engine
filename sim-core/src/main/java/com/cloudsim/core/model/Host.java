package com.cloudsim.core.model;

import com.cloudsim.core.Hasher64;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Physical Host entity owning authoritative resource admission and active VM/Cloudlet execution.
 */
public final class Host {

    private final long id;
    private final ResourceCapacity totalCapacity;
    private ResourceCapacity availableCapacity;
    private final Map<Long, Vm> admittedVms = new LinkedHashMap<>();
    private final Map<Long, Map<Long, Cloudlet>> vmActiveCloudlets = new LinkedHashMap<>();
    private long totalExecutedMicroMi;
    private long perEntitySeq;

    public Host(long id, ResourceCapacity totalCapacity) {
        if (id < 1L) {
            throw new IllegalArgumentException("Host id must be >= 1, got " + id);
        }
        this.id = id;
        this.totalCapacity = Objects.requireNonNull(totalCapacity, "totalCapacity must not be null");
        this.availableCapacity = totalCapacity;
    }

    public long id() {
        return id;
    }

    public ResourceCapacity totalCapacity() {
        return totalCapacity;
    }

    public ResourceCapacity availableCapacity() {
        return availableCapacity;
    }

    public long totalExecutedMicroMi() {
        return totalExecutedMicroMi;
    }

    public long perEntitySeq() {
        return perEntitySeq;
    }

    public long nextSeq() {
        return perEntitySeq++;
    }

    public Map<Long, Vm> admittedVms() {
        return Collections.unmodifiableMap(admittedVms);
    }

    /**
     * Authoritative host admission check; prevents negative resources on concurrent placement races.
     */
    public boolean tryAdmitVm(Vm vm) {
        if (!availableCapacity.fits(vm.requested())) {
            return false;
        }
        availableCapacity = availableCapacity.subtract(vm.requested());
        admittedVms.put(vm.id(), vm);
        vmActiveCloudlets.put(vm.id(), new LinkedHashMap<>());
        return true;
    }

    public boolean releaseVm(long vmId) {
        Vm removed = admittedVms.remove(vmId);
        if (removed == null) {
            return false;
        }
        availableCapacity = availableCapacity.add(removed.requested());
        vmActiveCloudlets.remove(vmId);
        return true;
    }

    public Map<Long, Cloudlet> activeCloudletsOnVm(long vmId) {
        return vmActiveCloudlets.get(vmId);
    }

    public void addExecutedMicroMi(long microMi) {
        if (microMi > 0L) {
            this.totalExecutedMicroMi += microMi;
        }
    }

    public long stateHash() {
        long h = Hasher64.mix64(id);
        h = Hasher64.combine(h, totalCapacity.mips());
        h = Hasher64.combine(h, availableCapacity.mips());
        h = Hasher64.combine(h, availableCapacity.cores());
        h = Hasher64.combine(h, availableCapacity.ramMb());
        h = Hasher64.combine(h, totalExecutedMicroMi);
        h = Hasher64.combine(h, perEntitySeq);
        for (Long vmId : admittedVms.keySet()) {
            h = Hasher64.combine(h, vmId);
        }
        return h;
    }
}
