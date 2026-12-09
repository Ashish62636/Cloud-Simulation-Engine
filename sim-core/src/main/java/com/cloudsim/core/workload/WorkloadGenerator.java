package com.cloudsim.core.workload;

import com.cloudsim.core.Hasher64;
import com.cloudsim.core.PartitionRouter;
import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.model.ResourceCapacity;

import java.util.SplittableRandom;

/**
 * Deterministic seeded workload generator producing hosts, VMs, and Poisson Cloudlet arrivals.
 */
public final class WorkloadGenerator {

    private WorkloadGenerator() {
    }

    /**
     * Populates a {@link SimulationEngine} with deterministic hosts, VMs, and Poisson-arriving Cloudlets.
     */
    public static void populate(SimulationEngine engine, WorkloadSpec spec) {
        long seed = Hasher64.entitySeed(engine.config().runSeed(), PartitionRouter.BROKER_ENTITY_ID);
        SplittableRandom rng = new SplittableRandom(seed);

        for (int i = 0; i < spec.hostCount(); i++) {
            engine.addHost("host-" + i, spec.hostCapacity());
        }

        for (int i = 0; i < spec.vmCount(); i++) {
            engine.submitVm("vm-" + i, spec.vmCapacity(), 0L);
        }

        long currentArrivalUs = spec.firstCloudletAtUs();
        for (int i = 0; i < spec.cloudletCount(); i++) {
            if (i > 0) {
                currentArrivalUs += samplePoissonInterArrivalUs(rng, spec.meanInterArrivalUs());
            }
            long lengthMi = sampleLengthMi(rng, spec.minCloudletLengthMi(), spec.maxCloudletLengthMi());
            engine.submitCloudlet("cloudlet-" + i, lengthMi, spec.cloudletPes(), currentArrivalUs);
        }
    }

    private static long samplePoissonInterArrivalUs(SplittableRandom rng, long meanInterArrivalUs) {
        if (meanInterArrivalUs <= 0L) {
            return 0L;
        }
        // StrictMath.log guarantees bit-identical results across platforms.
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

    /**
     * Workload configuration for deterministic scenario generation.
     */
    public record WorkloadSpec(
            int hostCount,
            ResourceCapacity hostCapacity,
            int vmCount,
            ResourceCapacity vmCapacity,
            int cloudletCount,
            long firstCloudletAtUs,
            long meanInterArrivalUs,
            long minCloudletLengthMi,
            long maxCloudletLengthMi,
            int cloudletPes
    ) {
        public WorkloadSpec {
            if (hostCount < 1 || vmCount < 0 || cloudletCount < 0) {
                throw new IllegalArgumentException("Counts must be valid (hosts >= 1)");
            }
            if (minCloudletLengthMi <= 0L || maxCloudletLengthMi < minCloudletLengthMi) {
                throw new IllegalArgumentException("Invalid cloudlet length bounds");
            }
            if (cloudletPes <= 0) {
                throw new IllegalArgumentException("cloudletPes must be > 0");
            }
        }
    }
}
