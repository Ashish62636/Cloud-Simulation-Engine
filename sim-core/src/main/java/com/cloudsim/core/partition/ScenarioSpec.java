package com.cloudsim.core.partition;

import com.cloudsim.core.EntityRegistry;
import com.cloudsim.core.Hasher64;
import com.cloudsim.core.PartitionRouter;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;

/**
 * Deterministic scenario snapshot usable identically by single-node and distributed partitions.
 */
public record ScenarioSpec(
        List<HostInit> hosts,
        List<VmInit> vms,
        List<CloudletInit> cloudlets,
        WorkloadSpec workloadSpec
) {

    public ScenarioSpec {
        hosts = List.copyOf(Objects.requireNonNull(hosts, "hosts must not be null"));
        vms = List.copyOf(Objects.requireNonNull(vms, "vms must not be null"));
        cloudlets = List.copyOf(Objects.requireNonNull(cloudlets, "cloudlets must not be null"));
    }

    public ScenarioSpec(List<HostInit> hosts, List<VmInit> vms, List<CloudletInit> cloudlets) {
        this(hosts, vms, cloudlets, null);
    }

    public record HostInit(long id, String name, ResourceCapacity capacity) {
    }

    public record VmInit(long id, String name, ResourceCapacity requested, long submitAtUs) {
    }

    public record CloudletInit(long id, String name, long lengthMi, int requiredPes, long submitAtUs) {
    }

    /**
     * Generates the exact same deterministic entity IDs, Poisson arrivals, and task lengths as
     * {@link com.cloudsim.core.workload.WorkloadGenerator}.
     */
    public static ScenarioSpec fromWorkload(long runSeed, WorkloadSpec spec) {
        EntityRegistry registry = new EntityRegistry();
        long seed = Hasher64.entitySeed(runSeed, PartitionRouter.BROKER_ENTITY_ID);
        SplittableRandom rng = new SplittableRandom(seed);

        List<HostInit> hosts = new ArrayList<>(spec.hostCount());
        for (int i = 0; i < spec.hostCount(); i++) {
            String name = "host-" + i;
            long id = registry.register(name);
            hosts.add(new HostInit(id, name, spec.hostCapacity()));
        }

        List<VmInit> vms = new ArrayList<>(spec.vmCount());
        for (int i = 0; i < spec.vmCount(); i++) {
            String name = "vm-" + i;
            long id = registry.register(name);
            vms.add(new VmInit(id, name, spec.vmCapacity(), 0L));
        }

        List<CloudletInit> cloudlets = new ArrayList<>(spec.cloudletCount());
        long currentArrivalUs = spec.firstCloudletAtUs();
        for (int i = 0; i < spec.cloudletCount(); i++) {
            if (i > 0) {
                currentArrivalUs += samplePoissonInterArrivalUs(rng, spec.meanInterArrivalUs());
            }
            long lengthMi = sampleLengthMi(rng, spec.minCloudletLengthMi(), spec.maxCloudletLengthMi());
            String name = "cloudlet-" + i;
            long id = registry.register(name);
            cloudlets.add(new CloudletInit(id, name, lengthMi, spec.cloudletPes(), currentArrivalUs));
        }

        return new ScenarioSpec(hosts, vms, cloudlets, spec);
    }

    /**
     * Builds only the host subset of a {@link WorkloadSpec}, avoiding allocating millions of
     * Broker cloudlet records on host-only worker partitions.
     */
    public static ScenarioSpec hostsOnlyFromWorkload(long runSeed, WorkloadSpec spec) {
        EntityRegistry registry = new EntityRegistry();
        List<HostInit> hosts = new ArrayList<>(spec.hostCount());
        for (int i = 0; i < spec.hostCount(); i++) {
            String name = "host-" + i;
            long id = registry.register(name);
            hosts.add(new HostInit(id, name, spec.hostCapacity()));
        }
        return new ScenarioSpec(hosts, List.of(), List.of(), spec);
    }

    public long totalHostMips() {
        long total = 0L;
        for (HostInit host : hosts) {
            total += host.capacity().mips();
        }
        return total;
    }

    private static long samplePoissonInterArrivalUs(SplittableRandom rng, long meanInterArrivalUs) {
        if (meanInterArrivalUs <= 0L) {
            return 0L;
        }
        double u = 1.0 - rng.nextDouble();
        long delta = Math.round(-StrictMath.log(u) * meanInterArrivalUs);
        return Math.max(1L, delta);
    }

    private static long sampleLengthMi(SplittableRandom rng, long minMi, long maxMi) {
        if (minMi == maxMi) {
            return minMi;
        }
        return rng.nextLong(minMi, maxMi + 1L);
    }
}
