package com.cloudsim.bench;

import com.cloudsim.coordinator.CoordinatorGrpcServer;
import com.cloudsim.coordinator.InMemoryRunQueueStore;
import com.cloudsim.coordinator.RunRequest;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.SimulationSignature;
import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.scheduler.BestFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.RoundRobinCloudletScheduler;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.core.workload.WorkloadGenerator;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import com.cloudsim.worker.WorkerGrpcClient;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.micrometer.core.instrument.Timer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Executes single-node baseline, multi-worker distributed gRPC scaling sweeps ({@code N = 1,2,4,8}),
 * and lookahead sensitivity studies while verifying exact determinism against single-node hashes.
 */
public final class DistributedScalingBenchmark {

    private static final long RUN_TIMEOUT_MINUTES = 30L;

    public List<BenchmarkMeasurement> runScalingSuite(
            WorkloadTier tier, long seed, long latencyUs, List<Integer> workerCounts) throws Exception {
        WorkloadSpec spec = tier.toWorkloadSpec();
        SingleNodeOutcome single = runSingleNode(seed, latencyUs, spec);

        List<BenchmarkMeasurement> results = new ArrayList<>();
        results.add(new BenchmarkMeasurement(
                "single-node",
                tier,
                "SINGLE_NODE",
                1,
                latencyUs,
                single.wallMs,
                single.stats.totalEventsProcessed(),
                0L,
                0.0,
                0.0,
                0.0,
                eventsPerSec(single.stats.totalEventsProcessed(), single.wallMs),
                1.0,
                1.0,
                BenchmarkMeasurement.compactDigest(single.stats.signature()),
                true
        ));

        ScenarioSpec scenario = ScenarioSpec.fromWorkload(seed, spec);
        for (int n : workerCounts) {
            BenchmarkMeasurement dist = runDistributed(
                    "dist-n" + n,
                    tier,
                    seed,
                    n,
                    latencyUs,
                    scenario,
                    single.wallMs,
                    single.stats.signature()
            );
            results.add(dist);
        }
        return results;
    }

    public List<BenchmarkMeasurement> runLookaheadSensitivity(
            WorkloadTier tier, long seed, int workerCount, List<Long> latenciesUs) throws Exception {
        WorkloadSpec spec = tier.toWorkloadSpec();
        ScenarioSpec scenario = ScenarioSpec.fromWorkload(seed, spec);
        List<BenchmarkMeasurement> results = new ArrayList<>();
        for (long latencyUs : latenciesUs) {
            SingleNodeOutcome baseline = runSingleNode(seed, latencyUs, spec);
            results.add(runDistributed(
                    "lookahead-" + latencyUs + "us",
                    tier,
                    seed,
                    workerCount,
                    latencyUs,
                    scenario,
                    baseline.wallMs,
                    baseline.stats.signature()
            ));
        }
        return results;
    }

    private SingleNodeOutcome runSingleNode(long seed, long latencyUs, WorkloadSpec spec) {
        RunConfig config = new RunConfig(seed, 1, latencyUs, false);
        SimulationEngine engine = new SimulationEngine(
                config,
                new BestFitVmAllocationPolicy(),
                new RoundRobinCloudletScheduler());
        WorkloadGenerator.populate(engine, spec);
        long startNs = System.nanoTime();
        SimulationStats stats = engine.run();
        long wallMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);
        return new SingleNodeOutcome(stats, wallMs);
    }

    private BenchmarkMeasurement runDistributed(
            String label,
            WorkloadTier tier,
            long seed,
            int workerCount,
            long latencyUs,
            ScenarioSpec scenario,
            long singleNodeWallMs,
            SimulationSignature expectedSignature) throws Exception {

        RunConfig distConfig = new RunConfig(seed, workerCount, latencyUs, false);
        RunRequest req = new RunRequest(
                "bench-" + label + "-" + seed,
                distConfig,
                scenario,
                VmAllocationPolicyType.BEST_FIT,
                CloudletSchedulerType.ROUND_ROBIN,
                120_000L,
                0L,
                0
        );

        List<WorkerGrpcClient> workers = new ArrayList<>(workerCount);
        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), null, Math.max(16, workerCount), 60_000L)) {
            server.start();
            for (int i = 0; i < workerCount; i++) {
                ManagedChannel ch = ManagedChannelBuilder.forAddress("localhost", server.port())
                        .maxInboundMessageSize(64 * 1024 * 1024)
                        .usePlaintext()
                        .build();
                WorkerGrpcClient w = new WorkerGrpcClient(
                        "bench-worker-" + i, ch, true, null, 2_000L, null);
                w.start();
                workers.add(w);
            }

            long startNs = System.nanoTime();
            SimulationStats stats = server.submitRun(req).get(RUN_TIMEOUT_MINUTES, TimeUnit.MINUTES);
            long wallMs = Math.max(1L, (System.nanoTime() - startNs) / 1_000_000L);

            long windows = server.service().metrics().windowsCompletedCount();
            Timer barrierTimer = server.service().metrics().registry()
                    .find("sim_barrier_wait_seconds")
                    .timer();
            double barrierWaitMs = barrierTimer != null ? barrierTimer.totalTime(TimeUnit.MILLISECONDS) : 0.0;
            double barrierPct = Math.min(100.0, (barrierWaitMs / wallMs) * 100.0);
            double eventsPerWindow = windows == 0L ? 0.0 : (double) stats.totalEventsProcessed() / windows;
            double speedup = (double) singleNodeWallMs / wallMs;
            double efficiency = speedup / workerCount;
            boolean matches = stats.signature().matchesCoreDigests(expectedSignature);

            return new BenchmarkMeasurement(
                    label,
                    tier,
                    "DISTRIBUTED_GRPC",
                    workerCount,
                    latencyUs,
                    wallMs,
                    stats.totalEventsProcessed(),
                    windows,
                    eventsPerWindow,
                    barrierWaitMs,
                    barrierPct,
                    eventsPerSec(stats.totalEventsProcessed(), wallMs),
                    speedup,
                    efficiency,
                    BenchmarkMeasurement.compactDigest(stats.signature()),
                    matches
            );
        } finally {
            for (WorkerGrpcClient w : workers) {
                try {
                    w.close();
                } catch (Exception ignored) {
                    // ignore cleanup failure
                }
            }
        }
    }

    private static double eventsPerSec(long events, long wallMs) {
        return events / (Math.max(1L, wallMs) / 1000.0);
    }

    private record SingleNodeOutcome(SimulationStats stats, long wallMs) {
    }
}
