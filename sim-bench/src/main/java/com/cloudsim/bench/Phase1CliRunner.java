package com.cloudsim.bench;

import com.cloudsim.core.RunConfig;
import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.scheduler.BestFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.FirstFitCloudletScheduler;
import com.cloudsim.core.workload.WorkloadGenerator;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;

/**
 * CLI runner for Phase 1 single-node simulation smoke checks and quick benchmarks.
 */
public final class Phase1CliRunner {

    private Phase1CliRunner() {
    }

    public static void main(String[] args) {
        long seed = args.length > 0 ? Long.parseLong(args[0]) : 42L;
        int cloudlets = args.length > 1 ? Integer.parseInt(args[1]) : 250_000;

        RunConfig config = RunConfig.of(seed, 1, 10_000L);
        WorkloadSpec spec = new WorkloadSpec(
                8,
                new ResourceCapacity(8000L, 8, 16384L, 4000L, 100_000L),
                16,
                new ResourceCapacity(2000L, 2, 2048L, 500L, 5000L),
                cloudlets,
                0L,
                500_000L,
                100L,
                500L,
                1
        );

        SimulationEngine engine = new SimulationEngine(
                config,
                new BestFitVmAllocationPolicy(),
                new FirstFitCloudletScheduler());
        WorkloadGenerator.populate(engine, spec);

        long startNs = System.nanoTime();
        SimulationStats stats = engine.run();
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;

        System.out.printf(
                "seed=%d wallMs=%d events=%d lazyCancelled=%d completed=%d makespanUs=%d util=%.4f sig=%s%n",
                seed,
                elapsedMs,
                stats.totalEventsProcessed(),
                stats.lazyCancelledEvents(),
                stats.completedCloudlets(),
                stats.makespanUs(),
                stats.cpuUtilization(),
                stats.signature());
    }
}
