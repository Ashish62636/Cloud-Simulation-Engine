package com.cloudsim.core;

import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.Host;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.workload.WorkloadGenerator;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import static org.assertj.core.api.Assertions.assertThat;

class SimulationPropertiesTest {

    @Property(tries = 30)
    void resourcesNeverGoNegativeAndSameSeedIsDeterministic(
            @ForAll long seed,
            @ForAll @IntRange(min = 1, max = 6) int hostCount,
            @ForAll @IntRange(min = 1, max = 12) int vmCount,
            @ForAll @IntRange(min = 1, max = 60) int cloudletCount,
            @ForAll @IntRange(min = 1, max = 20_000) int latencyTicks
    ) {
        WorkloadSpec spec = new WorkloadSpec(
                hostCount,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 20_000L),
                vmCount,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                cloudletCount,
                0L,
                15_000L,
                500L,
                5000L,
                1
        );

        RunConfig config = RunConfig.of(seed, 1, latencyTicks);
        SimulationEngine first = new SimulationEngine(config);
        WorkloadGenerator.populate(first, spec);
        SimulationStats stats1 = first.run();

        SimulationEngine second = new SimulationEngine(config);
        WorkloadGenerator.populate(second, spec);
        SimulationStats stats2 = second.run();

        assertThat(stats1.signature()).isEqualTo(stats2.signature());
        assertThat(stats1.makespanUs()).isGreaterThanOrEqualTo(0L);
        assertThat(stats1.placedVms() + stats1.rejectedVms()).isEqualTo(vmCount);

        for (Host host : first.hosts().values()) {
            ResourceCapacity avail = host.availableCapacity();
            ResourceCapacity total = host.totalCapacity();
            assertThat(avail.mips()).isBetween(0L, total.mips());
            assertThat(avail.cores()).isBetween(0, total.cores());
            assertThat(avail.ramMb()).isBetween(0L, total.ramMb());
        }
    }
}
