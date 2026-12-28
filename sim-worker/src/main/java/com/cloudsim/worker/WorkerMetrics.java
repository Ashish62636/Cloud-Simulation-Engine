package com.cloudsim.worker;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Micrometer Prometheus metrics registry for a {@code sim-worker} runtime.
 *
 * <p>Avoids high-cardinality {@code run_id} labels so Prometheus series remain bounded
 * across arbitrary numbers of simulation runs.
 */
public final class WorkerMetrics {

    private final PrometheusMeterRegistry registry;
    private final Counter eventsProcessedTotal;
    private final Counter vmRejectionsTotal;
    private final Timer windowDurationTimer;
    private final Timer checkpointDurationTimer;
    private final AtomicInteger queueDepth = new AtomicInteger(0);
    private final AtomicReference<Double> clockDriftSeconds = new AtomicReference<>(0.0);
    private final AtomicReference<Double> vmAllocationEfficiency = new AtomicReference<>(1.0);

    public WorkerMetrics() {
        this.registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        this.eventsProcessedTotal = Counter.builder("sim_events_processed_total")
                .description("Total discrete simulation events executed by this worker")
                .register(registry);
        this.vmRejectionsTotal = Counter.builder("sim_vm_rejections_total")
                .description("Total VM placements authoritatively rejected by hosts")
                .register(registry);
        this.windowDurationTimer = Timer.builder("sim_window_duration_seconds")
                .description("Wall-clock compute time spent executing a worker barrier window")
                .publishPercentileHistogram(true)
                .register(registry);
        this.checkpointDurationTimer = Timer.builder("sim_checkpoint_duration_seconds")
                .description("Wall-clock time spent exporting and writing worker partition snapshots")
                .publishPercentileHistogram(true)
                .register(registry);

        Gauge.builder("sim_event_queue_depth", queueDepth, AtomicInteger::get)
                .description("Current local DES priority-queue depth on this worker")
                .register(registry);
        Gauge.builder("sim_clock_drift", clockDriftSeconds, AtomicReference::get)
                .description("Difference in seconds between local partition clock and global window start")
                .register(registry);
        Gauge.builder("sim_vm_allocation_efficiency", vmAllocationEfficiency, AtomicReference::get)
                .description("Ratio of successfully placed VMs to requested VMs on Broker partition")
                .register(registry);
    }

    public void recordWindow(
            long eventsProcessed,
            long durationNs,
            int currentQueueDepth,
            double currentClockDriftSeconds,
            boolean ownsBroker,
            int vmRejectionsDelta,
            double currentVmEfficiency) {
        if (eventsProcessed > 0L) {
            eventsProcessedTotal.increment(eventsProcessed);
        }
        windowDurationTimer.record(Math.max(0L, durationNs), TimeUnit.NANOSECONDS);
        queueDepth.set(Math.max(0, currentQueueDepth));
        clockDriftSeconds.set(Math.max(0.0, currentClockDriftSeconds));
        if (ownsBroker) {
            if (vmRejectionsDelta > 0) {
                vmRejectionsTotal.increment(vmRejectionsDelta);
            }
            vmAllocationEfficiency.set(currentVmEfficiency);
        }
    }

    public void recordCheckpoint(long durationNs) {
        checkpointDurationTimer.record(Math.max(0L, durationNs), TimeUnit.NANOSECONDS);
    }

    public void resetIdle() {
        queueDepth.set(0);
        clockDriftSeconds.set(0.0);
    }

    public String scrape() {
        return registry.scrape();
    }

    public PrometheusMeterRegistry registry() {
        return registry;
    }
}
