package com.cloudsim.core;

import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.Cloudlet;
import com.cloudsim.core.model.CloudletState;
import com.cloudsim.core.model.Host;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.model.Vm;
import com.cloudsim.core.model.VmState;
import com.cloudsim.core.scheduler.BestFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.FirstFitCloudletScheduler;
import com.cloudsim.core.scheduler.RoundRobinCloudletScheduler;
import com.cloudsim.core.workload.WorkloadGenerator;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class SimulationEngineTest {

    @Test
    void goldenHandComputedTwoCloudletFairShareScenario() {
        RunConfig config = new RunConfig(1L, 1, 10_000L, true);
        SimulationEngine engine = new SimulationEngine(config);

        engine.addHost("host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L));
        Vm vm = engine.submitVm("vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L);
        Cloudlet c1 = engine.submitCloudlet("c-1", 10_000L, 1, 0L);
        Cloudlet c2 = engine.submitCloudlet("c-2", 6_000L, 1, 4_000_000L);

        SimulationStats stats = engine.run();

        assertThat(vm.state()).isEqualTo(VmState.RUNNING);
        assertThat(c1.state()).isEqualTo(CloudletState.DONE);
        assertThat(c2.state()).isEqualTo(CloudletState.DONE);

        assertThat(c2.startedAtUs()).isEqualTo(4_010_000L);
        assertThat(c2.finishedAtUs()).isEqualTo(16_010_000L);
        assertThat(c1.startedAtUs()).isEqualTo(30_000L);
        assertThat(c1.finishedAtUs()).isEqualTo(16_030_000L);

        assertThat(stats.completedCloudlets()).isEqualTo(2);
        assertThat(stats.lazyCancelledEvents()).isEqualTo(2L);
        assertThat(stats.makespanUs()).isEqualTo(16_050_000L);
        assertThat(stats.rejectedVms()).isZero();
        assertThat(stats.signature().debugFullLogSha256()).hasSize(64);
    }

    @Test
    void bestFitPolicyAndRoundRobinCloudletSchedulerDistributeCorrectly() {
        RunConfig config = RunConfig.singleNode(7L);
        SimulationEngine engine = new SimulationEngine(
                config,
                new BestFitVmAllocationPolicy(),
                new RoundRobinCloudletScheduler());

        Host bigHost = engine.addHost("host-big", new ResourceCapacity(4000L, 4, 8192L, 2000L, 20_000L));
        Host snugHost = engine.addHost("host-snug", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L));

        Vm vm1 = engine.submitVm("vm-1", new ResourceCapacity(1000L, 1, 1024L, 100L, 1000L), 0L);
        Vm vm2 = engine.submitVm("vm-2", new ResourceCapacity(1000L, 1, 1024L, 100L, 1000L), 0L);
        Vm vmReject = engine.submitVm("vm-too-large", new ResourceCapacity(5000L, 1, 1024L, 100L, 1000L), 0L);

        Cloudlet c1 = engine.submitCloudlet("c-1", 1000L, 1, 50_000L);
        Cloudlet c2 = engine.submitCloudlet("c-2", 1000L, 1, 50_000L);

        SimulationStats stats = engine.run();

        assertThat(vm1.hostId()).isEqualTo(snugHost.id());
        assertThat(vm2.hostId()).isEqualTo(snugHost.id());
        assertThat(bigHost.admittedVms()).isEmpty();
        assertThat(vmReject.state()).isEqualTo(VmState.REJECTED);
        assertThat(stats.placedVms()).isEqualTo(2);
        assertThat(stats.rejectedVms()).isEqualTo(1);
        assertThat(c1.vmId()).isNotEqualTo(c2.vmId());
    }

    @Test
    void determinismAcross100RunsProducesIdenticalHashes() {
        WorkloadSpec spec = new WorkloadSpec(
                4,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                8,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                120,
                0L,
                25_000L,
                500L,
                4000L,
                1
        );

        SimulationSignature baseline = runWithSpec(new RunConfig(123456L, 1, 10_000L, true), spec)
                .signature();

        for (int i = 0; i < 100; i++) {
            SimulationSignature current = runWithSpec(new RunConfig(123456L, 1, 10_000L, true), spec)
                    .signature();
            assertThat(current).isEqualTo(baseline);
        }
    }

    @Test
    void oneMillionEventRunCompletesDeterministically() {
        // 200,000 cloudlets * 4 events each (SUBMIT, EXEC_REQUEST, FINISH, COMPLETE) + VM events >= 800k;
        // 250,000 cloudlets guarantees > 1,000,000 processed events.
        WorkloadSpec spec = new WorkloadSpec(
                8,
                new ResourceCapacity(8000L, 8, 16384L, 4000L, 100_000L),
                16,
                new ResourceCapacity(2000L, 2, 2048L, 500L, 5000L),
                250_000,
                0L,
                500_000L,
                100L,
                500L,
                1
        );

        SimulationStats run1 = runWithSpec(new RunConfig(98765L, 1, 10_000L, false), spec);
        SimulationStats run2 = runWithSpec(new RunConfig(98765L, 1, 10_000L, false), spec);

        assertThat(run1.totalEventsProcessed()).isGreaterThanOrEqualTo(1_000_000L);
        assertThat(run1.completedCloudlets()).isEqualTo(250_000);
        assertThat(run1.signature()).isEqualTo(run2.signature());
    }

    private static SimulationStats runWithSpec(RunConfig config, WorkloadSpec spec) {
        SimulationEngine engine = new SimulationEngine(
                config,
                new BestFitVmAllocationPolicy(),
                new FirstFitCloudletScheduler());
        WorkloadGenerator.populate(engine, spec);
        return engine.run();
    }
}
