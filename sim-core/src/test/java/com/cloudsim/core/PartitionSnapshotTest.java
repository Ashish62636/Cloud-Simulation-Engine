package com.cloudsim.core;

import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.PartitionExecutor;
import com.cloudsim.core.partition.PartitionSnapshot;
import com.cloudsim.core.partition.PartitionSummaryData;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.BestFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.FirstFitCloudletScheduler;
import com.cloudsim.core.scheduler.FirstFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.RoundRobinCloudletScheduler;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionSnapshotTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4})
    void snapshotAndRestoreMidRunMatchesUninterruptedRunBitForBit(int workerCount) {
        WorkloadSpec spec = new WorkloadSpec(
                4,
                new ResourceCapacity(3000L, 3, 8192L, 2000L, 40_000L),
                10, // induces both placed VMs and rejections
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                80,
                0L,
                15_000L,
                400L,
                3000L,
                1
        );
        long seed = 4242L;
        RunConfig config = new RunConfig(seed, workerCount, 10_000L, true);
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(seed, spec);

        SimulationStats expected = runWithSnapshotRestore(config, scenario, -1);
        SimulationStats restored = runWithSnapshotRestore(config, scenario, 4);

        assertThat(restored).isEqualTo(expected);
        assertThat(restored.signature()).isEqualTo(expected.signature());
    }

    private static SimulationStats runWithSnapshotRestore(
            RunConfig config, ScenarioSpec scenario, long snapshotAtWindow) {
        int n = config.workerCount();
        List<PartitionExecutor> workers = createExecutors(config, scenario);
        List<List<RemoteEvent>> inboundBuffers = new ArrayList<>(n);
        for (int p = 0; p < n; p++) {
            inboundBuffers.add(new ArrayList<>());
        }

        long lookahead = config.networkLatencyTicks();
        long windowId = 0;
        boolean restoredOnce = false;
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
            windowId++;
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

            if (snapshotAtWindow > 0 && windowId == snapshotAtWindow && !restoredOnce) {
                restoredOnce = true;
                List<PartitionSnapshot> snaps = new ArrayList<>(n);
                for (int p = 0; p < n; p++) {
                    snaps.add(workers.get(p).exportSnapshot(windowId));
                }
                // Advance original workers by 2 windows to verify fresh restore is independent
                for (int extra = 0; extra < 2; extra++) {
                    for (int p = 0; p < n; p++) {
                        workers.get(p).executeWindow(tEnd + (extra + 1) * lookahead, List.of());
                    }
                }
                List<PartitionExecutor> freshWorkers = createExecutors(config, scenario);
                for (int p = 0; p < n; p++) {
                    freshWorkers.get(p).restoreSnapshot(snaps.get(p));
                }
                workers = freshWorkers;
            }
        }

        List<PartitionSummaryData> summaries = new ArrayList<>(n);
        for (PartitionExecutor w : workers) {
            summaries.add(w.buildSummary());
        }
        return PartitionSummaryData.aggregate(scenario, summaries, config.captureFullEventLog());
    }

    private static List<PartitionExecutor> createExecutors(RunConfig config, ScenarioSpec scenario) {
        int n = config.workerCount();
        List<PartitionExecutor> workers = new ArrayList<>(n);
        for (int p = 0; p < n; p++) {
            workers.add(new PartitionExecutor(
                    config,
                    p,
                    scenario,
                    new BestFitVmAllocationPolicy(),
                    config.workerCount() == 1
                            ? new RoundRobinCloudletScheduler()
                            : new FirstFitCloudletScheduler()
            ));
        }
        return workers;
    }
}
