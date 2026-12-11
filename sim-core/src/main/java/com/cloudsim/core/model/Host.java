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

    public Snapshot toSnapshot() {
        java.util.List<Vm.Snapshot> vmSnapshots = new java.util.ArrayList<>(admittedVms.size());
        java.util.Map<Long, java.util.List<Long>> activeIds = new LinkedHashMap<>();
        for (Vm vm : admittedVms.values()) {
            vmSnapshots.add(vm.toSnapshot());
            Map<Long, Cloudlet> active = vmActiveCloudlets.get(vm.id());
            java.util.List<Long> ids = new java.util.ArrayList<>();
            if (active != null) {
                ids.addAll(active.keySet());
            }
            activeIds.put(vm.id(), ids);
        }
        return new Snapshot(
                id,
                totalCapacity,
                availableCapacity,
                totalExecutedMicroMi,
                perEntitySeq,
                vmSnapshots,
                activeIds
        );
    }

    public static Host fromSnapshot(Snapshot s, Map<Long, Cloudlet> hostCloudletLookup) {
        Host host = new Host(s.id(), s.totalCapacity());
        host.availableCapacity = s.availableCapacity();
        host.totalExecutedMicroMi = s.totalExecutedMicroMi();
        host.perEntitySeq = s.perEntitySeq();
        for (Vm.Snapshot vs : s.admittedVms()) {
            Vm vm = Vm.fromSnapshot(vs);
            host.admittedVms.put(vm.id(), vm);
            Map<Long, Cloudlet> activeMap = new LinkedHashMap<>();
            java.util.List<Long> activeIds = s.vmActiveCloudletIds().get(vm.id());
            if (activeIds != null) {
                for (Long cid : activeIds) {
                    Cloudlet c = hostCloudletLookup.get(cid);
                    if (c != null) {
                        activeMap.put(cid, c);
                    }
                }
            }
            host.vmActiveCloudlets.put(vm.id(), activeMap);
        }
        return host;
    }

    public record Snapshot(
            long id,
            ResourceCapacity totalCapacity,
            ResourceCapacity availableCapacity,
            long totalExecutedMicroMi,
            long perEntitySeq,
            java.util.List<Vm.Snapshot> admittedVms,
            Map<Long, java.util.List<Long>> vmActiveCloudletIds
    ) {
    }
}
