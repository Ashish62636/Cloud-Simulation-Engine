package com.cloudsim.coordinator;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Micrometer Prometheus metrics registry for {@code sim-coordinator}.
 *
 * <p>Histograms and counters deliberately omit unbounded {@code run_id} labels so
 * Prometheus time-series cardinality remains constant across arbitrarily many runs.
 */
public final class CoordinatorMetrics {

    private final PrometheusMeterRegistry registry;
    private final Counter eventsProcessedTotal;
    private final Counter windowsCompletedTotal;
    private final Timer barrierWaitTimer;
    private final Timer checkpointDurationTimer;
    private volatile Supplier<CoordinatorGrpcService.MetricsSnapshot> boundSnapshotSupplier;

    public CoordinatorMetrics() {
        this.registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        this.eventsProcessedTotal = Counter.builder("sim_events_processed_total")
                .description("Total simulation events processed across active and completed runs")
                .register(registry);
        this.windowsCompletedTotal = Counter.builder("sim_windows_completed_total")
                .description("Total barrier time windows completed across simulation runs")
                .register(registry);
        this.barrierWaitTimer = Timer.builder("sim_barrier_wait_seconds")
                .description("Coordinator barrier round-trip wait time per window")
                .publishPercentileHistogram(true)
                .register(registry);
        this.checkpointDurationTimer = Timer.builder("sim_checkpoint_duration_seconds")
                .description("Coordinator end-to-end atomic checkpoint duration")
                .publishPercentileHistogram(true)
                .register(registry);
    }

    public void bindSnapshot(Supplier<CoordinatorGrpcService.MetricsSnapshot> snapshotSupplier) {
        this.boundSnapshotSupplier = Objects.requireNonNull(snapshotSupplier, "snapshotSupplier must not be null");
        Supplier<CoordinatorGrpcService.MetricsSnapshot> ref = this.boundSnapshotSupplier;
        Gauge.builder("sim_workers_demand", ref, s -> s.get().workersDemand())
                .strongReference(true)
                .description("Total worker pods demanded (busy + pending + recovering)")
                .register(registry);
        Gauge.builder("sim_workers_connected", ref, s -> s.get().workersConnected())
                .strongReference(true)
                .description("Total connected worker pods")
                .register(registry);
        Gauge.builder("sim_workers_idle", ref, s -> s.get().workersIdle())
                .strongReference(true)
                .description("Connected idle worker pods")
                .register(registry);
        Gauge.builder("sim_workers_busy", ref, s -> s.get().workersBusy())
                .strongReference(true)
                .description("Connected busy worker pods")
                .register(registry);
        Gauge.builder("sim_runs_pending", ref, s -> s.get().pendingRuns())
                .strongReference(true)
                .description("Pending simulation runs in queue")
                .register(registry);
        Gauge.builder("sim_runs_recovering", ref, s -> s.get().recoveringRuns())
                .strongReference(true)
                .description("Simulation runs currently recovering")
                .register(registry);
        Gauge.builder("sim_events_per_window", ref, s -> s.get().eventsPerWindowAvg())
                .strongReference(true)
                .description("Average simulation events executed per barrier window")
                .register(registry);

        FunctionCounter.builder("sim_runs_completed_total", ref,
                        s -> (double) s.get().completedRunsTotal())
                .description("Completed simulation runs")
                .register(registry);
        FunctionCounter.builder("sim_runs_failed_total", ref,
                        s -> (double) s.get().failedRunsTotal())
                .description("Failed simulation runs")
                .register(registry);
        FunctionCounter.builder("sim_runs_rejected_total", ref,
                        s -> (double) s.get().rejectedRunsTotal())
                .description("Rejected simulation runs")
                .register(registry);
        FunctionCounter.builder("sim_recovery_attempts_total", ref,
                        s -> (double) s.get().recoveryAttemptsTotal())
                .description("Total worker crash recovery attempts")
                .register(registry);
    }

    public long windowsCompletedCount() {
        return Math.round(windowsCompletedTotal.count());
    }

    public long eventsProcessedCount() {
        return Math.round(eventsProcessedTotal.count());
    }

    public void recordBarrierWindow(long waitDurationNs, long eventsInWindow) {
        barrierWaitTimer.record(Math.max(0L, waitDurationNs), TimeUnit.NANOSECONDS);
        windowsCompletedTotal.increment();
        if (eventsInWindow > 0L) {
            eventsProcessedTotal.increment(eventsInWindow);
        }
    }

    public void recordCheckpoint(long durationNs) {
        checkpointDurationTimer.record(Math.max(0L, durationNs), TimeUnit.NANOSECONDS);
    }

    public String scrape() {
        return registry.scrape();
    }

    public PrometheusMeterRegistry registry() {
        return registry;
    }
}
