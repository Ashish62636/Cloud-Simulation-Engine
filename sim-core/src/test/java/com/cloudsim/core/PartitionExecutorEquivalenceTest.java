package com.cloudsim.core;

import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.PartitionExecutor;
import com.cloudsim.core.partition.PartitionSummaryData;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.partition.ScenarioSpec.CloudletInit;
import com.cloudsim.core.partition.ScenarioSpec.HostInit;
import com.cloudsim.core.partition.ScenarioSpec.VmInit;
import com.cloudsim.core.scheduler.BestFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.FirstFitCloudletScheduler;
import com.cloudsim.core.scheduler.RoundRobinCloudletScheduler;
import com.cloudsim.core.workload.WorkloadGenerator;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionExecutorEquivalenceTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8})
    void goldenScenarioMatchesSingleNodeAcrossWorkerCounts(int workerCount) {
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)),
                List.of(
                        new CloudletInit(3L, "c-1", 10_000L, 1, 0L),
                        new CloudletInit(4L, "c-2", 6_000L, 1, 4_000_000L)
                )
        );

        SimulationEngine singleNode = new SimulationEngine(new RunConfig(1L, 1, 10_000L, true));
        singleNode.addHost("host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L));
        singleNode.submitVm("vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L);
        singleNode.submitCloudlet("c-1", 10_000L, 1, 0L);
        singleNode.submitCloudlet("c-2", 6_000L, 1, 4_000_000L);
        SimulationStats expected = singleNode.run();

        SimulationStats distributed = runInMemoryBarrierLoop(
                new RunConfig(1L, workerCount, 10_000L, true), scenario, false);

        assertThat(distributed.makespanUs()).isEqualTo(expected.makespanUs());
        assertThat(distributed.totalEventsProcessed()).isEqualTo(expected.totalEventsProcessed());
        assertThat(distributed.lazyCancelledEvents()).isEqualTo(expected.lazyCancelledEvents());
        assertThat(distributed.completedCloudlets()).isEqualTo(expected.completedCloudlets());
        assertThat(distributed.cpuUtilization()).isEqualTo(expected.cpuUtilization());
        assertThat(distributed.signature()).isEqualTo(expected.signature());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8})
    void multiHostPoissonWorkloadMatchesSingleNodeAcrossWorkerCounts(int workerCount) {
        WorkloadSpec spec = new WorkloadSpec(
                6,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                12,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                150,
                0L,
                20_000L,
                400L,
                3500L,
                1
        );
        long seed = 99991L;

        SimulationEngine baselineEngine = new SimulationEngine(
                new RunConfig(seed, 1, 10_000L, true),
                new BestFitVmAllocationPolicy(),
                new RoundRobinCloudletScheduler());
        WorkloadGenerator.populate(baselineEngine, spec);
        SimulationStats expected = baselineEngine.run();

        ScenarioSpec scenario = ScenarioSpec.fromWorkload(seed, spec);
        SimulationStats distributed = runInMemoryBarrierLoop(
                new RunConfig(seed, workerCount, 10_000L, true), scenario, true);

        assertThat(distributed).isEqualTo(expected);
    }

    @Test
    void overcommittedPlacementTriggersAuthoritativeRejectionIdentically() {
        WorkloadSpec spec = new WorkloadSpec(
                2,
                new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L),
                6, // fits only 4 VMs across 2 hosts -> 2 rejected
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                20,
                0L,
                5_000L,
                500L,
                1000L,
                1
        );
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(77L, spec);
        SimulationStats n1 = runInMemoryBarrierLoop(new RunConfig(77L, 1, 10_000L, true), scenario, false);
        SimulationStats n4 = runInMemoryBarrierLoop(new RunConfig(77L, 4, 10_000L, true), scenario, false);

        assertThat(n1.placedVms()).isEqualTo(4);
        assertThat(n1.rejectedVms()).isEqualTo(2);
        assertThat(n4).isEqualTo(n1);
    }

    private static SimulationStats runInMemoryBarrierLoop(
            RunConfig config, ScenarioSpec scenario, boolean bestFitAndRoundRobin) {
        int n = config.workerCount();
        List<PartitionExecutor> workers = new ArrayList<>(n);
        List<List<RemoteEvent>> inboundBuffers = new ArrayList<>(n);
        for (int p = 0; p < n; p++) {
            workers.add(new PartitionExecutor(
                    config,
                    p,
                    scenario,
                    bestFitAndRoundRobin
                            ? new BestFitVmAllocationPolicy()
                            : new com.cloudsim.core.scheduler.FirstFitVmAllocationPolicy(),
                    bestFitAndRoundRobin
                            ? new RoundRobinCloudletScheduler()
                            : new FirstFitCloudletScheduler()
            ));
            inboundBuffers.add(new ArrayList<>());
        }

        long lookahead = config.networkLatencyTicks();
        while (true) {
            long tStart = Long.MAX_VALUE;
            for (int p = 0; p < n; p++) {
                tStart = Math.min(tStart, workers.get(p).nextLocalEventTimeUs());
                for (RemoteEvent buffered : inboundBuffers.get(p)) {
                    tStart = Math.min(tStart, buffered.event().timestampUs());
                }
            }
            if (tStart == Long.MAX_VALUE) {
                break;
            }
            long tEnd = tStart > Long.MAX_VALUE - lookahead ? Long.MAX_VALUE : tStart + lookahead;

            List<List<RemoteEvent>> nextInbound = new ArrayList<>(n);
            for (int p = 0; p < n; p++) {
                nextInbound.add(new ArrayList<>());
            }
            for (int p = 0; p < n; p++) {
                List<RemoteEvent> inbound = inboundBuffers.get(p);
                Collections.sort(inbound);
                PartitionExecutor.WindowStepResult step = workers.get(p).executeWindow(tEnd, inbound);
                for (RemoteEvent out : step.outgoingRemoteEvents()) {
                    long target = out.event().targetEntityId();
                    int dest = target == PartitionRouter.BROKER_ENTITY_ID
                            ? PartitionRouter.partitionForBroker()
                            : PartitionRouter.partitionForHost(target, n);
                    nextInbound.get(dest).add(out);
                }
            }
            inboundBuffers = nextInbound;
        }

        List<PartitionSummaryData> summaries = new ArrayList<>(n);
        for (PartitionExecutor w : workers) {
            summaries.add(w.buildSummary());
        }
        return PartitionSummaryData.aggregate(scenario, summaries, config.captureFullEventLog());
    }
}
