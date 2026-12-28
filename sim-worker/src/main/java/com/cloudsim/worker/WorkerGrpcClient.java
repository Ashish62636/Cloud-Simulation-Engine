package com.cloudsim.worker;

import com.cloudsim.checkpoint.CheckpointStore;
import com.cloudsim.proto.v1.CheckpointAck;
import com.cloudsim.proto.v1.CoordinatorMessage;
import com.cloudsim.proto.v1.Heartbeat;
import com.cloudsim.proto.v1.PartitionSummary;
import com.cloudsim.proto.v1.RegisterWorker;
import com.cloudsim.proto.v1.RestoreAck;
import com.cloudsim.proto.v1.SimulationCoordinatorServiceGrpc;
import com.cloudsim.proto.v1.WindowDone;
import com.cloudsim.proto.v1.WorkerMessage;
import com.cloudsim.proto.v1.WorkerStatusProto;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * gRPC streaming client connecting a pooled worker to {@code sim-coordinator}.
 */
public final class WorkerGrpcClient implements AutoCloseable {

    public static final long DEFAULT_HEARTBEAT_INTERVAL_MS = 2_000L;

    private static final Logger LOG = Logger.getLogger(WorkerGrpcClient.class.getName());

    private final String workerPodId;
    private final ManagedChannel channel;
    private final boolean ownsChannel;
    private final PartitionWorkerSession session;
    private final long heartbeatIntervalMs;
    private final Consumer<Boolean> busyStateListener;
    private final ExecutorService dispatchExecutor;
    private final ScheduledExecutorService heartbeatExecutor;
    private final Object sendLock = new Object();
    private final Object busyLock = new Object();
    private final CountDownLatch doneLatch = new CountDownLatch(1);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicBoolean draining = new AtomicBoolean(false);

    private volatile StreamObserver<WorkerMessage> requestObserver;
    private volatile Throwable terminalError;

    public WorkerGrpcClient(String workerPodId, ManagedChannel channel, boolean ownsChannel) {
        this(workerPodId, channel, ownsChannel, null, DEFAULT_HEARTBEAT_INTERVAL_MS, null);
    }

    public WorkerGrpcClient(
            String workerPodId,
            ManagedChannel channel,
            boolean ownsChannel,
            CheckpointStore checkpointStore,
            long heartbeatIntervalMs,
            Consumer<Boolean> busyStateListener) {
        this(workerPodId, channel, ownsChannel, checkpointStore, heartbeatIntervalMs, busyStateListener, null);
    }

    public WorkerGrpcClient(
            String workerPodId,
            ManagedChannel channel,
            boolean ownsChannel,
            CheckpointStore checkpointStore,
            long heartbeatIntervalMs,
            Consumer<Boolean> busyStateListener,
            WorkerMetrics metrics) {
        this.workerPodId = Objects.requireNonNull(workerPodId, "workerPodId must not be null");
        this.channel = Objects.requireNonNull(channel, "channel must not be null");
        this.ownsChannel = ownsChannel;
        this.session = new PartitionWorkerSession(checkpointStore, metrics);
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.busyStateListener = busyStateListener;
        this.dispatchExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "worker-dispatch-" + workerPodId);
            t.setDaemon(true);
            return t;
        });
        this.heartbeatExecutor = heartbeatIntervalMs > 0
                ? Executors.newSingleThreadScheduledExecutor(r -> {
                    Thread t = new Thread(r, "worker-heartbeat-" + workerPodId);
                    t.setDaemon(true);
                    return t;
                })
                : null;
    }

    public void start() {
        SimulationCoordinatorServiceGrpc.SimulationCoordinatorServiceStub stub =
                SimulationCoordinatorServiceGrpc.newStub(channel);

        this.requestObserver = stub.runSimulation(new StreamObserver<>() {
            @Override
            public void onNext(CoordinatorMessage message) {
                dispatchExecutor.execute(() -> handleCoordinatorMessage(message));
            }

            @Override
            public void onError(Throwable t) {
                if (!closed.get()) {
                    terminalError = t;
                    LOG.log(Level.WARNING, "Worker stream error for " + workerPodId, t);
                }
                doneLatch.countDown();
            }

            @Override
            public void onCompleted() {
                doneLatch.countDown();
            }
        });

        send(WorkerMessage.newBuilder()
                .setRegisterWorker(RegisterWorker.newBuilder()
                        .setWorkerPodId(workerPodId)
                        .setStatus(WorkerStatusProto.WORKER_STATUS_IDLE)
                        .build())
                .build());

        if (heartbeatExecutor != null) {
            heartbeatExecutor.scheduleAtFixedRate(
                    this::sendHeartbeatSafely,
                    heartbeatIntervalMs,
                    heartbeatIntervalMs,
                    TimeUnit.MILLISECONDS);
        }
    }

    private void sendHeartbeatSafely() {
        if (closed.get() || requestObserver == null) {
            return;
        }
        String runId = session.currentRunId();
        send(WorkerMessage.newBuilder()
                .setHeartbeat(Heartbeat.newBuilder()
                        .setWorkerPodId(workerPodId)
                        .setRunId(runId == null ? "" : runId)
                        .setPartitionId(session.currentPartitionId())
                        .setWindowId(session.lastCompletedWindowId())
                        .build())
                .build());
    }

    private void handleCoordinatorMessage(CoordinatorMessage message) {
        try {
            switch (message.getPayloadCase()) {
                case ASSIGN_PARTITION -> {
                    session.onAssignPartition(message.getAssignPartition());
                    notifyBusyState(true);
                }
                case WINDOW_START -> {
                    List<WindowDone> frames = session.onWindowStart(message.getWindowStart());
                    for (WindowDone frame : frames) {
                        send(WorkerMessage.newBuilder().setWindowDone(frame).build());
                    }
                }
                case CHECKPOINT -> {
                    CheckpointAck ack = session.onCheckpoint(message.getCheckpoint());
                    send(WorkerMessage.newBuilder().setCheckpointAck(ack).build());
                }
                case RESTORE_PARTITION -> {
                    RestoreAck ack = session.onRestorePartition(message.getRestorePartition());
                    send(WorkerMessage.newBuilder().setRestoreAck(ack).build());
                }
                case SHUTDOWN -> {
                    if ("TERMINATE".equals(message.getShutdown().getReason())) {
                        notifyBusyState(false);
                        completeStream();
                        doneLatch.countDown();
                        break;
                    }
                    if (session.isBusy()) {
                        PartitionSummary summary = session.onShutdown(message.getShutdown());
                        send(WorkerMessage.newBuilder().setPartitionSummary(summary).build());
                    }
                    notifyBusyState(false);
                    synchronized (busyLock) {
                        busyLock.notifyAll();
                    }
                }
                case PAYLOAD_NOT_SET -> LOG.warning("Received empty CoordinatorMessage");
            }
        } catch (Throwable ex) {
            terminalError = ex;
            LOG.log(Level.SEVERE, "Worker execution failure on " + workerPodId, ex);
            synchronized (sendLock) {
                if (requestObserver != null && !closed.get()) {
                    requestObserver.onError(ex);
                }
            }
            notifyBusyState(false);
            doneLatch.countDown();
        }
    }

    private void notifyBusyState(boolean busy) {
        if (busyStateListener != null) {
            try {
                busyStateListener.accept(busy);
            } catch (Exception ex) {
                LOG.log(Level.FINE, "Busy listener threw exception", ex);
            }
        }
    }

    public boolean isReady() {
        return !closed.get() && !draining.get() && requestObserver != null;
    }

    public boolean isBusy() {
        return session.isBusy();
    }

    /**
     * Marks this worker as draining and waits up to {@code timeout} for any active partition run
     * to finish before closing the stream gracefully.
     */
    public void drainGracefully(long timeout, TimeUnit unit) {
        draining.set(true);
        long deadlineNanos = System.nanoTime() + Math.max(0L, unit.toNanos(timeout));
        synchronized (busyLock) {
            while (session.isBusy() && !closed.get()) {
                long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
                if (remainingMs <= 0) {
                    break;
                }
                try {
                    busyLock.wait(Math.min(remainingMs, 500L));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        completeStream();
        doneLatch.countDown();
    }

    private void send(WorkerMessage msg) {
        synchronized (sendLock) {
            if (requestObserver != null && !closed.get()) {
                requestObserver.onNext(msg);
            }
        }
    }

    private void completeStream() {
        synchronized (sendLock) {
            if (requestObserver != null && closed.compareAndSet(false, true)) {
                requestObserver.onCompleted();
            }
        }
    }

    public boolean awaitCompletion(long timeout, TimeUnit unit) throws InterruptedException {
        return doneLatch.await(timeout, unit);
    }

    public Throwable terminalError() {
        return terminalError;
    }

    @Override
    public void close() {
        completeStream();
        if (heartbeatExecutor != null) {
            heartbeatExecutor.shutdownNow();
        }
        dispatchExecutor.shutdown();
        if (ownsChannel) {
            channel.shutdown();
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                channel.shutdownNow();
            }
        }
    }
}
