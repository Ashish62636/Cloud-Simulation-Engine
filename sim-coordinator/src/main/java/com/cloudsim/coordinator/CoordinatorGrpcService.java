package com.cloudsim.coordinator;

import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.Checkpoint;
import com.cloudsim.proto.v1.CoordinatorMessage;
import com.cloudsim.proto.v1.RegisterWorker;
import com.cloudsim.proto.v1.Shutdown;
import com.cloudsim.proto.v1.SimulationCoordinatorServiceGrpc;
import com.cloudsim.proto.v1.WindowStart;
import com.cloudsim.proto.v1.WorkerMessage;
import io.grpc.stub.StreamObserver;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * gRPC bidirectional-streaming service hosting pooled worker registration and gang-scheduled
 * barrier simulation runs.
 */
public final class CoordinatorGrpcService
        extends SimulationCoordinatorServiceGrpc.SimulationCoordinatorServiceImplBase
        implements AutoCloseable {

    private final Object poolLock = new Object();
    private final Deque<GrpcWorkerChannel> idleWorkers = new ArrayDeque<>();
    private final List<GrpcWorkerChannel> allConnectedWorkers = new ArrayList<>();
    private final Deque<PendingRun> pendingRuns = new ArrayDeque<>();
    private final ExecutorService runExecutor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "coordinator-run");
        t.setDaemon(true);
        return t;
    });

    public int idleWorkerCount() {
        synchronized (poolLock) {
            return idleWorkers.size();
        }
    }

    /**
     * Submits a run to the coordinator queue. Gang-schedules execution as soon as {@code N}
     * idle workers are registered.
     */
    public CompletableFuture<SimulationStats> submitRun(RunRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        PendingRun pending = new PendingRun(request, new CompletableFuture<>());
        synchronized (poolLock) {
            pendingRuns.addLast(pending);
            tryScheduleHeadRunLocked();
        }
        return pending.resultFuture;
    }

    @Override
    public StreamObserver<WorkerMessage> runSimulation(
            StreamObserver<CoordinatorMessage> responseObserver) {
        GrpcWorkerChannel channel = new GrpcWorkerChannel(responseObserver);

        return new StreamObserver<>() {
            @Override
            public void onNext(WorkerMessage message) {
                switch (message.getPayloadCase()) {
                    case REGISTER_WORKER -> handleRegister(channel, message.getRegisterWorker());
                    case WINDOW_DONE -> {
                        BarrierRunSession session = channel.activeSession;
                        if (session != null) {
                            session.onWindowDone(message.getWindowDone());
                        }
                    }
                    case PARTITION_SUMMARY -> {
                        BarrierRunSession session = channel.activeSession;
                        if (session != null) {
                            session.onPartitionSummary(message.getPartitionSummary());
                        }
                    }
                    case CHECKPOINT_ACK, HEARTBEAT, PAYLOAD_NOT_SET -> {
                        // Phase 3 checkpoint ACKs and heartbeats
                    }
                }
            }

            @Override
            public void onError(Throwable t) {
                channel.markClosed();
                handleDisconnect(channel, t);
            }

            @Override
            public void onCompleted() {
                channel.complete();
                handleDisconnect(channel, new IllegalStateException("Worker stream closed"));
            }
        };
    }

    private void handleRegister(GrpcWorkerChannel channel, RegisterWorker msg) {
        channel.workerPodId = msg.getWorkerPodId();
        synchronized (poolLock) {
            if (!allConnectedWorkers.contains(channel)) {
                allConnectedWorkers.add(channel);
            }
            if (channel.activeSession == null && !idleWorkers.contains(channel)) {
                idleWorkers.addLast(channel);
            }
            tryScheduleHeadRunLocked();
        }
    }

    private void handleDisconnect(GrpcWorkerChannel channel, Throwable cause) {
        BarrierRunSession active;
        synchronized (poolLock) {
            idleWorkers.remove(channel);
            allConnectedWorkers.remove(channel);
            active = channel.activeSession;
        }
        if (active != null) {
            active.fail(cause);
        }
    }

    private void tryScheduleHeadRunLocked() {
        while (!pendingRuns.isEmpty()) {
            PendingRun head = pendingRuns.peekFirst();
            int required = head.request.config().workerCount();
            if (idleWorkers.size() < required) {
                return;
            }
            pendingRuns.pollFirst();
            List<GrpcWorkerChannel> assigned = new ArrayList<>(required);
            for (int i = 0; i < required; i++) {
                assigned.add(idleWorkers.pollFirst());
            }
            List<WorkerChannel> workerViews = new ArrayList<>(assigned);
            BarrierRunSession session = new BarrierRunSession(head.request, workerViews);
            for (GrpcWorkerChannel w : assigned) {
                w.activeSession = session;
            }

            runExecutor.execute(() -> {
                try {
                    SimulationStats stats = session.executeBlocking();
                    head.resultFuture.complete(stats);
                } catch (Throwable ex) {
                    session.fail(ex);
                    head.resultFuture.completeExceptionally(ex);
                } finally {
                    synchronized (poolLock) {
                        for (GrpcWorkerChannel w : assigned) {
                            if (allConnectedWorkers.contains(w)) {
                                w.activeSession = null;
                                idleWorkers.addLast(w);
                            }
                        }
                        tryScheduleHeadRunLocked();
                    }
                }
            });
        }
    }

    public void terminateAllWorkers() {
        List<GrpcWorkerChannel> snapshot;
        synchronized (poolLock) {
            snapshot = new ArrayList<>(allConnectedWorkers);
        }
        Shutdown terminate = Shutdown.newBuilder()
                .setRunId("")
                .setReason("TERMINATE")
                .build();
        for (GrpcWorkerChannel w : snapshot) {
            try {
                w.sendShutdown(terminate);
                w.complete();
            } catch (RuntimeException ignored) {
                // Worker may already have closed
            }
        }
    }

    @Override
    public void close() {
        terminateAllWorkers();
        runExecutor.shutdown();
        try {
            runExecutor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            runExecutor.shutdownNow();
        }
    }

    private record PendingRun(
            RunRequest request,
            CompletableFuture<SimulationStats> resultFuture) {
    }

    private static final class GrpcWorkerChannel implements WorkerChannel {
        private final StreamObserver<CoordinatorMessage> outbound;
        private final Object sendLock = new Object();
        private volatile String workerPodId = "unknown";
        private volatile BarrierRunSession activeSession;
        private boolean streamClosed;

        GrpcWorkerChannel(StreamObserver<CoordinatorMessage> outbound) {
            this.outbound = outbound;
        }

        @Override
        public String workerPodId() {
            return workerPodId;
        }

        @Override
        public void sendAssignPartition(AssignPartition msg) {
            send(CoordinatorMessage.newBuilder().setAssignPartition(msg).build());
        }

        @Override
        public void sendWindowStart(WindowStart msg) {
            send(CoordinatorMessage.newBuilder().setWindowStart(msg).build());
        }

        @Override
        public void sendCheckpoint(Checkpoint msg) {
            send(CoordinatorMessage.newBuilder().setCheckpoint(msg).build());
        }

        @Override
        public void sendShutdown(Shutdown msg) {
            send(CoordinatorMessage.newBuilder().setShutdown(msg).build());
        }

        private void send(CoordinatorMessage msg) {
            synchronized (sendLock) {
                if (!streamClosed) {
                    outbound.onNext(msg);
                }
            }
        }

        void complete() {
            synchronized (sendLock) {
                if (!streamClosed) {
                    streamClosed = true;
                    try {
                        outbound.onCompleted();
                    } catch (RuntimeException ignored) {
                        // Stream may already be half-closed
                    }
                }
            }
        }

        void markClosed() {
            synchronized (sendLock) {
                streamClosed = true;
            }
        }
    }
}
