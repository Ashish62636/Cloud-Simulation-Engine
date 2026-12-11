package com.cloudsim.worker;

import com.cloudsim.proto.v1.CheckpointAck;
import com.cloudsim.proto.v1.CoordinatorMessage;
import com.cloudsim.proto.v1.PartitionSummary;
import com.cloudsim.proto.v1.RegisterWorker;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * gRPC streaming client connecting a pooled worker to {@code sim-coordinator}.
 */
public final class WorkerGrpcClient implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(WorkerGrpcClient.class.getName());

    private final String workerPodId;
    private final ManagedChannel channel;
    private final boolean ownsChannel;
    private final PartitionWorkerSession session = new PartitionWorkerSession();
    private final ExecutorService dispatchExecutor;
    private final Object sendLock = new Object();
    private final CountDownLatch doneLatch = new CountDownLatch(1);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private volatile StreamObserver<WorkerMessage> requestObserver;
    private volatile Throwable terminalError;

    public WorkerGrpcClient(String workerPodId, ManagedChannel channel, boolean ownsChannel) {
        this.workerPodId = Objects.requireNonNull(workerPodId, "workerPodId must not be null");
        this.channel = Objects.requireNonNull(channel, "channel must not be null");
        this.ownsChannel = ownsChannel;
        this.dispatchExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "worker-dispatch-" + workerPodId);
            t.setDaemon(true);
            return t;
        });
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
    }

    private void handleCoordinatorMessage(CoordinatorMessage message) {
        try {
            switch (message.getPayloadCase()) {
                case ASSIGN_PARTITION -> session.onAssignPartition(message.getAssignPartition());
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
                case SHUTDOWN -> {
                    if (session.isBusy()) {
                        PartitionSummary summary = session.onShutdown(message.getShutdown());
                        send(WorkerMessage.newBuilder().setPartitionSummary(summary).build());
                    }
                    if ("TERMINATE".equals(message.getShutdown().getReason())) {
                        completeStream();
                        doneLatch.countDown();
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
            doneLatch.countDown();
        }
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
