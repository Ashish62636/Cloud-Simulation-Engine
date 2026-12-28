package com.cloudsim.core.partition;

import com.cloudsim.core.Event;
import com.cloudsim.core.EventType;
import com.cloudsim.core.PartitionRouter;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.SimClock;
import com.cloudsim.core.SimUnits;
import com.cloudsim.core.SimulationSignature;
import com.cloudsim.core.model.Cloudlet;
import com.cloudsim.core.model.CloudletState;
import com.cloudsim.core.model.Host;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.model.Vm;
import com.cloudsim.core.model.VmState;
import com.cloudsim.core.partition.RemoteEvent.CloudletDispatch;
import com.cloudsim.core.partition.ScenarioSpec.CloudletInit;
import com.cloudsim.core.partition.ScenarioSpec.HostInit;
import com.cloudsim.core.partition.ScenarioSpec.VmInit;
import com.cloudsim.core.scheduler.CloudletScheduler;
import com.cloudsim.core.scheduler.CloudletScheduler.VmView;
import com.cloudsim.core.scheduler.RoundRobinCloudletScheduler;
import com.cloudsim.core.scheduler.VmAllocationPolicy;
import com.cloudsim.core.scheduler.VmAllocationPolicy.HostView;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;

/**
 * Partition-scoped deterministic DES executor.
 *
 * <p>When {@code workerCount == 1}, partition 0 runs both the Broker LP and all Hosts.
 * When {@code workerCount >= 2}, partition 0 runs the dedicated Broker LP and partitions
 * {@code 1..workerCount-1} each run their assigned subset of Hosts.
 */
public final class PartitionExecutor {

    private final RunConfig config;
    private final int partitionId;
    private final boolean ownsBroker;
    private final boolean ownsHosts;

    private final SimClock clock = new SimClock();
    private final PriorityQueue<RemoteEvent> localQueue = new PriorityQueue<>();

    // Broker state (populated only when ownsBroker == true)
    private final TreeMap<Long, ResourceCapacity> brokerHostShadows = new TreeMap<>();
    private final TreeMap<Long, Vm> brokerVms = new TreeMap<>();
    private final TreeMap<Long, Cloudlet> brokerCloudlets = new TreeMap<>();
    private final Set<Long> dispatchedCloudletIds = new HashSet<>();
    private final Deque<Long> waitingCloudletIds = new ArrayDeque<>();
    private final VmAllocationPolicy vmAllocationPolicy;
    private final CloudletScheduler cloudletScheduler;
    private long brokerSeq;
    private int placedVms;
    private int rejectedVms;
    private int completedCloudlets;

    // Host partition state (populated only when ownsHosts == true)
    private final TreeMap<Long, Host> localHosts = new TreeMap<>();
    private final TreeMap<Long, Cloudlet> hostCloudlets = new TreeMap<>();

    private final SimulationSignature.Accumulator signatureAccumulator =
            new SimulationSignature.Accumulator();
    private final List<Event> debugEventLog;

    private long totalEventsProcessed;
    private long lazyCancelledEvents;

    public PartitionExecutor(
            RunConfig config,
            int partitionId,
            ScenarioSpec scenario,
            VmAllocationPolicy vmAllocationPolicy,
            CloudletScheduler cloudletScheduler) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        if (partitionId < 0 || partitionId >= config.workerCount()) {
            throw new IllegalArgumentException(
                    "partitionId " + partitionId + " out of bounds for workers=" + config.workerCount());
        }
        Objects.requireNonNull(scenario, "scenario must not be null");
        this.partitionId = partitionId;
        this.ownsBroker = partitionId == PartitionRouter.partitionForBroker();
        this.ownsHosts = config.workerCount() == 1 || partitionId >= 1;
        this.vmAllocationPolicy =
                Objects.requireNonNull(vmAllocationPolicy, "vmAllocationPolicy must not be null");
        this.cloudletScheduler =
                Objects.requireNonNull(cloudletScheduler, "cloudletScheduler must not be null");
        this.debugEventLog = config.captureFullEventLog() ? new ArrayList<>() : null;

        initializeFromScenario(scenario);
    }

    private void initializeFromScenario(ScenarioSpec scenario) {
        if (ownsBroker) {
            for (HostInit h : scenario.hosts()) {
                brokerHostShadows.put(h.id(), h.capacity());
            }
            for (VmInit v : scenario.vms()) {
                Vm vm = new Vm(v.id(), v.requested(), v.submitAtUs());
                brokerVms.put(vm.id(), vm);
                localQueue.add(RemoteEvent.plain(new Event(
                        v.submitAtUs(),
                        PartitionRouter.BROKER_ENTITY_ID,
                        brokerSeq++,
                        EventType.VM_CREATE,
                        PartitionRouter.BROKER_ENTITY_ID,
                        vm.id(),
                        0L
                )));
            }
            for (CloudletInit c : scenario.cloudlets()) {
                Cloudlet cloudlet = new Cloudlet(c.id(), c.lengthMi(), c.requiredPes(), c.submitAtUs());
                brokerCloudlets.put(cloudlet.id(), cloudlet);
                localQueue.add(RemoteEvent.plain(new Event(
                        c.submitAtUs(),
                        PartitionRouter.BROKER_ENTITY_ID,
                        brokerSeq++,
                        EventType.CLOUDLET_SUBMIT,
                        PartitionRouter.BROKER_ENTITY_ID,
                        cloudlet.id(),
                        0L
                )));
            }
        }

        if (ownsHosts) {
            for (HostInit h : scenario.hosts()) {
                if (PartitionRouter.partitionForHost(h.id(), config.workerCount()) == partitionId) {
                    localHosts.put(h.id(), new Host(h.id(), h.capacity()));
                }
            }
        }
    }

    public int partitionId() {
        return partitionId;
    }

    public boolean ownsBroker() {
        return ownsBroker;
    }

    public SimClock clock() {
        return clock;
    }

    public int localQueueSize() {
        return localQueue.size();
    }

    public int requestedVmCount() {
        return brokerVms.size();
    }

    public int placedVmCount() {
        return placedVms;
    }

    public int rejectedVmCount() {
        return rejectedVms;
    }

    public boolean hasNextLocalEvent() {
        return !localQueue.isEmpty();
    }

    public long nextLocalEventTimeUs() {
        RemoteEvent next = localQueue.peek();
        return next == null ? Long.MAX_VALUE : next.event().timestampUs();
    }

    /**
     * Exports a complete deterministic snapshot of this partition at a window boundary.
     */
    public PartitionSnapshot exportSnapshot(long windowId) {
        List<RemoteEvent> queueCopy = new ArrayList<>(localQueue);
        Collections.sort(queueCopy);

        List<Vm.Snapshot> vmSnaps = new ArrayList<>(brokerVms.size());
        for (Vm vm : brokerVms.values()) {
            vmSnaps.add(vm.toSnapshot());
        }
        List<Cloudlet.Snapshot> brokerCloudletSnaps = new ArrayList<>(brokerCloudlets.size());
        for (Cloudlet c : brokerCloudlets.values()) {
            brokerCloudletSnaps.add(c.toSnapshot());
        }
        List<Long> dispatchedIds = new ArrayList<>(dispatchedCloudletIds);
        Collections.sort(dispatchedIds);
        List<Long> waitingIds = new ArrayList<>(waitingCloudletIds);

        int rrIndex = cloudletScheduler instanceof RoundRobinCloudletScheduler rr ? rr.nextIndex() : 0;

        List<Host.Snapshot> hostSnaps = new ArrayList<>(localHosts.size());
        for (Host h : localHosts.values()) {
            hostSnaps.add(h.toSnapshot());
        }
        List<Cloudlet.Snapshot> hostCloudletSnaps = new ArrayList<>(hostCloudlets.size());
        for (Cloudlet c : hostCloudlets.values()) {
            hostCloudletSnaps.add(c.toSnapshot());
        }

        return new PartitionSnapshot(
                windowId,
                partitionId,
                clock.now(),
                queueCopy,
                new TreeMap<>(brokerHostShadows),
                vmSnaps,
                brokerCloudletSnaps,
                dispatchedIds,
                waitingIds,
                brokerSeq,
                placedVms,
                rejectedVms,
                completedCloudlets,
                rrIndex,
                hostSnaps,
                hostCloudletSnaps,
                signatureAccumulator.eventCount(),
                signatureAccumulator.eventHashXor(),
                signatureAccumulator.eventHashSum(),
                totalEventsProcessed,
                lazyCancelledEvents,
                debugEventLog == null ? List.of() : List.copyOf(debugEventLog)
        );
    }

    /**
     * Restores this partition's complete state from a previously exported {@link PartitionSnapshot}.
     */
    public void restoreSnapshot(PartitionSnapshot snap) {
        if (snap.partitionId() != this.partitionId) {
            throw new IllegalArgumentException(
                    "Snapshot partition " + snap.partitionId() + " != " + this.partitionId);
        }
        clock.restoreTick(snap.clockTickUs());
        localQueue.clear();
        localQueue.addAll(snap.localQueueEvents());

        brokerHostShadows.clear();
        brokerHostShadows.putAll(snap.brokerHostShadows());

        brokerVms.clear();
        for (Vm.Snapshot vs : snap.brokerVms()) {
            brokerVms.put(vs.id(), Vm.fromSnapshot(vs));
        }

        brokerCloudlets.clear();
        for (Cloudlet.Snapshot cs : snap.brokerCloudlets()) {
            brokerCloudlets.put(cs.id(), Cloudlet.fromSnapshot(cs));
        }

        dispatchedCloudletIds.clear();
        dispatchedCloudletIds.addAll(snap.dispatchedCloudletIds());

        waitingCloudletIds.clear();
        waitingCloudletIds.addAll(snap.waitingCloudletIds());

        this.brokerSeq = snap.brokerSeq();
        this.placedVms = snap.placedVms();
        this.rejectedVms = snap.rejectedVms();
        this.completedCloudlets = snap.completedCloudlets();

        if (cloudletScheduler instanceof RoundRobinCloudletScheduler rr) {
            rr.setNextIndex(snap.roundRobinNextIndex());
        }

        hostCloudlets.clear();
        for (Cloudlet.Snapshot cs : snap.hostCloudlets()) {
            hostCloudlets.put(cs.id(), Cloudlet.fromSnapshot(cs));
        }

        localHosts.clear();
        for (Host.Snapshot hs : snap.localHosts()) {
            localHosts.put(hs.id(), Host.fromSnapshot(hs, hostCloudlets));
        }

        signatureAccumulator.restoreEventCounters(
                snap.eventCount(), snap.eventHashXor(), snap.eventHashSum());
        this.totalEventsProcessed = snap.totalEventsProcessed();
        this.lazyCancelledEvents = snap.lazyCancelledEvents();

        if (debugEventLog != null) {
            debugEventLog.clear();
            debugEventLog.addAll(snap.debugExecutedEvents());
        }
    }

    /**
     * Injects inbound events for a barrier window and executes all local events strictly before
     * {@code tEndUs}, returning remote events targeting other partitions.
     */
    public WindowStepResult executeWindow(long tEndUs, List<RemoteEvent> inboundEvents) {
        if (inboundEvents != null && !inboundEvents.isEmpty()) {
            localQueue.addAll(inboundEvents);
        }

        List<RemoteEvent> outgoingRemote = new ArrayList<>();
        long windowProcessed = 0L;
        long windowCancelled = 0L;

        while (!localQueue.isEmpty() && localQueue.peek().event().timestampUs() < tEndUs) {
            RemoteEvent env = localQueue.poll();
            Event event = env.event();
            clock.advanceTo(event.timestampUs());

            if (isLazyCancelled(event)) {
                lazyCancelledEvents++;
                windowCancelled++;
                continue;
            }

            totalEventsProcessed++;
            windowProcessed++;
            signatureAccumulator.recordEvent(event);
            if (debugEventLog != null) {
                debugEventLog.add(event);
            }

            dispatch(env, outgoingRemote);
        }

        boolean hasNext = !localQueue.isEmpty();
        long nextTime = hasNext ? localQueue.peek().event().timestampUs() : Long.MAX_VALUE;
        return new WindowStepResult(
                hasNext,
                nextTime,
                outgoingRemote,
                windowProcessed,
                windowCancelled
        );
    }

    /**
     * Builds the partition summary after simulation completion.
     */
    public PartitionSummaryData buildSummary() {
        SimulationSignature.Accumulator finalAcc = new SimulationSignature.Accumulator();
        // Copy accumulated event metrics via a fresh merge, then add final entity state hashes
        finalAcc.merge(signatureAccumulator);

        long totalExecutedMicroMi = 0L;
        long totalWaitUs = 0L;
        int startedCloudlets = 0;

        if (ownsBroker) {
            for (Vm vm : brokerVms.values()) {
                finalAcc.recordEntityStateHash(vm.stateHash());
            }
            for (Cloudlet cloudlet : brokerCloudlets.values()) {
                if (!dispatchedCloudletIds.contains(cloudlet.id())) {
                    finalAcc.recordEntityStateHash(cloudlet.stateHash());
                }
            }
        }

        if (ownsHosts) {
            for (Host host : localHosts.values()) {
                finalAcc.recordEntityStateHash(host.stateHash());
                totalExecutedMicroMi += host.totalExecutedMicroMi();
            }
            for (Cloudlet cloudlet : hostCloudlets.values()) {
                finalAcc.recordEntityStateHash(cloudlet.stateHash());
                if (cloudlet.startedAtUs() >= 0L) {
                    totalWaitUs += cloudlet.waitTimeUs();
                    startedCloudlets++;
                }
            }
        }

        SimulationSignature sig = finalAcc.build(null);
        return new PartitionSummaryData(
                partitionId,
                sig.eventCount(),
                sig.eventHashXor(),
                sig.eventHashSum(),
                sig.entityCount(),
                sig.stateHashXor(),
                sig.stateHashSum(),
                lazyCancelledEvents,
                placedVms,
                rejectedVms,
                completedCloudlets,
                totalExecutedMicroMi,
                totalWaitUs,
                startedCloudlets,
                clock.now(),
                debugEventLog
        );
    }

    private boolean isLazyCancelled(Event event) {
        if (event.type() != EventType.CLOUDLET_FINISH) {
            return false;
        }
        Cloudlet cloudlet = hostCloudlets.get(event.payloadId());
        return cloudlet == null
                || cloudlet.state() != CloudletState.EXECUTING
                || cloudlet.scheduleVersion() != event.payloadValue();
    }

    private void emit(RemoteEvent env, List<RemoteEvent> outgoingRemote) {
        int destPartition = destinationPartition(env.event().targetEntityId());
        if (destPartition == partitionId) {
            localQueue.add(env);
        } else {
            outgoingRemote.add(env);
        }
    }

    private int destinationPartition(long targetEntityId) {
        if (targetEntityId == PartitionRouter.BROKER_ENTITY_ID) {
            return PartitionRouter.partitionForBroker();
        }
        return PartitionRouter.partitionForHost(targetEntityId, config.workerCount());
    }

    private void dispatch(RemoteEvent env, List<RemoteEvent> outgoingRemote) {
        Event event = env.event();
        long now = event.timestampUs();
        switch (event.type()) {
            case VM_CREATE -> handleVmCreate(now, event.payloadId(), outgoingRemote);
            case VM_PLACEMENT_REQUEST ->
                    handleVmPlacementRequest(now, event.targetEntityId(), event.payloadId(), env.vmRequested(), outgoingRemote);
            case HOST_PLACEMENT_ACK -> handleHostPlacementAck(now, event.payloadId(), outgoingRemote);
            case HOST_PLACEMENT_REJECT -> handleHostPlacementReject(now, event.payloadId());
            case VM_DESTROY -> handleVmDestroy(now, event.targetEntityId(), event.payloadId(), outgoingRemote);
            case VM_RELEASE_ACK -> handleVmReleaseAck(event.payloadId(), event.payloadValue());
            case CLOUDLET_SUBMIT -> handleCloudletSubmit(now, event.payloadId(), outgoingRemote);
            case CLOUDLET_EXEC_REQUEST -> handleCloudletExecRequest(
                    now, event.targetEntityId(), event.payloadId(), event.payloadValue(), env.cloudletDispatch(), outgoingRemote);
            case CLOUDLET_FINISH ->
                    handleCloudletFinish(now, event.targetEntityId(), event.payloadId(), outgoingRemote);
            case CLOUDLET_COMPLETE -> handleCloudletComplete(event.payloadId());
        }
    }

    private void handleVmCreate(long now, long vmId, List<RemoteEvent> outgoingRemote) {
        Vm vm = brokerVms.get(vmId);
        List<HostView> candidates = new ArrayList<>(brokerHostShadows.size());
        for (Map.Entry<Long, ResourceCapacity> entry : brokerHostShadows.entrySet()) {
            candidates.add(new HostView(entry.getKey(), entry.getValue()));
        }
        Optional<HostView> selected = vmAllocationPolicy.selectHost(vm.requested(), candidates);
        if (selected.isEmpty()) {
            vm.markRejected(now);
            rejectedVms++;
            return;
        }
        long hostId = selected.get().hostId();
        brokerHostShadows.put(hostId, selected.get().availableCapacity().subtract(vm.requested()));
        vm.markPlaced(hostId, now);

        emit(RemoteEvent.withVm(
                new Event(
                        now + config.networkLatencyTicks(),
                        PartitionRouter.BROKER_ENTITY_ID,
                        brokerSeq++,
                        EventType.VM_PLACEMENT_REQUEST,
                        hostId,
                        vmId,
                        0L
                ),
                vm.requested()
        ), outgoingRemote);
    }

    private void handleVmPlacementRequest(
            long now,
            long hostId,
            long vmId,
            ResourceCapacity requested,
            List<RemoteEvent> outgoingRemote) {
        Host host = localHosts.get(hostId);
        boolean admitted = false;
        if (host != null && requested != null) {
            Vm hostLocalVm = new Vm(vmId, requested, now);
            admitted = host.tryAdmitVm(hostLocalVm);
        }
        EventType replyType = admitted ? EventType.HOST_PLACEMENT_ACK : EventType.HOST_PLACEMENT_REJECT;
        long sourceId = host != null ? host.id() : hostId;
        long seq = host != null ? host.nextSeq() : 0L;

        emit(RemoteEvent.plain(new Event(
                now + config.networkLatencyTicks(),
                sourceId,
                seq,
                replyType,
                PartitionRouter.BROKER_ENTITY_ID,
                vmId,
                hostId
        )), outgoingRemote);
    }

    private void handleHostPlacementAck(long now, long vmId, List<RemoteEvent> outgoingRemote) {
        Vm vm = brokerVms.get(vmId);
        if (vm == null || vm.state() == VmState.DESTROYED) {
            return;
        }
        vm.markRunning(now);
        placedVms++;
        dispatchWaitingCloudlets(now, outgoingRemote);
    }

    private void handleHostPlacementReject(long now, long vmId) {
        Vm vm = brokerVms.get(vmId);
        if (vm == null) {
            return;
        }
        long hostId = vm.hostId();
        if (hostId >= 1L && brokerHostShadows.containsKey(hostId)) {
            brokerHostShadows.put(hostId, brokerHostShadows.get(hostId).add(vm.requested()));
        }
        vm.markRejected(now);
        rejectedVms++;
    }

    private void handleVmDestroy(
            long now,
            long targetEntityId,
            long vmId,
            List<RemoteEvent> outgoingRemote) {
        if (targetEntityId == PartitionRouter.BROKER_ENTITY_ID) {
            Vm vm = brokerVms.get(vmId);
            if (vm != null && (vm.state() == VmState.PLACED || vm.state() == VmState.RUNNING)) {
                long hostId = vm.hostId();
                vm.markDestroyed(now);
                if (hostId >= 1L) {
                    emit(RemoteEvent.plain(new Event(
                            now + config.networkLatencyTicks(),
                            PartitionRouter.BROKER_ENTITY_ID,
                            brokerSeq++,
                            EventType.VM_DESTROY,
                            hostId,
                            vmId,
                            0L
                    )), outgoingRemote);
                }
            }
            return;
        }
        Host host = localHosts.get(targetEntityId);
        if (host != null && host.releaseVm(vmId)) {
            emit(RemoteEvent.plain(new Event(
                    now + config.networkLatencyTicks(),
                    host.id(),
                    host.nextSeq(),
                    EventType.VM_RELEASE_ACK,
                    PartitionRouter.BROKER_ENTITY_ID,
                    vmId,
                    host.id()
            )), outgoingRemote);
        }
    }

    private void handleVmReleaseAck(long vmId, long hostId) {
        Vm vm = brokerVms.get(vmId);
        if (vm != null && brokerHostShadows.containsKey(hostId)) {
            brokerHostShadows.put(hostId, brokerHostShadows.get(hostId).add(vm.requested()));
        }
    }

    private void handleCloudletSubmit(long now, long cloudletId, List<RemoteEvent> outgoingRemote) {
        Cloudlet cloudlet = brokerCloudlets.get(cloudletId);
        if (!tryDispatchCloudlet(now, cloudlet, outgoingRemote)) {
            waitingCloudletIds.addLast(cloudletId);
        }
    }

    private void dispatchWaitingCloudlets(long now, List<RemoteEvent> outgoingRemote) {
        if (waitingCloudletIds.isEmpty()) {
            return;
        }
        int remaining = waitingCloudletIds.size();
        for (int i = 0; i < remaining; i++) {
            long cloudletId = waitingCloudletIds.pollFirst();
            Cloudlet cloudlet = brokerCloudlets.get(cloudletId);
            if (!tryDispatchCloudlet(now, cloudlet, outgoingRemote)) {
                waitingCloudletIds.addLast(cloudletId);
            }
        }
    }

    private boolean tryDispatchCloudlet(
            long now,
            Cloudlet cloudlet,
            List<RemoteEvent> outgoingRemote) {
        List<VmView> runningVms = collectRunningVms();
        Optional<VmView> selected = cloudletScheduler.selectVm(cloudlet.requiredPes(), runningVms);
        if (selected.isEmpty()) {
            return false;
        }
        VmView vmView = selected.get();
        cloudlet.markQueued(vmView.vmId(), vmView.hostId(), now);
        dispatchedCloudletIds.add(cloudlet.id());
        emit(RemoteEvent.withCloudlet(
                new Event(
                        now + config.networkLatencyTicks(),
                        PartitionRouter.BROKER_ENTITY_ID,
                        brokerSeq++,
                        EventType.CLOUDLET_EXEC_REQUEST,
                        vmView.hostId(),
                        cloudlet.id(),
                        vmView.vmId()
                ),
                new CloudletDispatch(
                        cloudlet.lengthMi(),
                        cloudlet.requiredPes(),
                        cloudlet.submittedAtUs(),
                        now
                )
        ), outgoingRemote);
        return true;
    }

    private List<VmView> collectRunningVms() {
        List<VmView> result = new ArrayList<>();
        for (Vm vm : brokerVms.values()) {
            if (vm.state() == VmState.RUNNING) {
                result.add(new VmView(
                        vm.id(),
                        vm.hostId(),
                        vm.requested().cores(),
                        vm.requested().mips()
                ));
            }
        }
        return result;
    }

    private void handleCloudletExecRequest(
            long now,
            long hostId,
            long cloudletId,
            long vmId,
            CloudletDispatch dispatch,
            List<RemoteEvent> outgoingRemote) {
        Host host = localHosts.get(hostId);
        if (host == null || dispatch == null) {
            return;
        }
        Vm hostedVm = host.admittedVms().get(vmId);
        Map<Long, Cloudlet> activeMap = host.activeCloudletsOnVm(vmId);
        if (hostedVm == null || activeMap == null) {
            return;
        }

        Cloudlet cloudlet = new Cloudlet(
                cloudletId, dispatch.lengthMi(), dispatch.requiredPes(), dispatch.submittedAtUs());
        cloudlet.markQueued(vmId, hostId, dispatch.queuedAtUs());
        hostCloudlets.put(cloudletId, cloudlet);

        advanceActiveCloudlets(host, activeMap, now);
        activeMap.put(cloudlet.id(), cloudlet);
        long allocatedMips = Math.max(1L, hostedVm.requested().mips() / activeMap.size());
        cloudlet.startExecution(now, allocatedMips);

        rescheduleActiveCloudlets(host, activeMap, now, allocatedMips, outgoingRemote);
    }

    private void handleCloudletFinish(
            long now,
            long hostId,
            long cloudletId,
            List<RemoteEvent> outgoingRemote) {
        Host host = localHosts.get(hostId);
        Cloudlet cloudlet = hostCloudlets.get(cloudletId);
        if (host == null || cloudlet == null) {
            return;
        }
        long vmId = cloudlet.vmId();
        Map<Long, Cloudlet> activeMap = host.activeCloudletsOnVm(vmId);
        if (activeMap == null) {
            return;
        }

        advanceActiveCloudlets(host, activeMap, now);
        activeMap.remove(cloudlet.id());
        cloudlet.markDone(now);

        emit(RemoteEvent.plain(new Event(
                now + config.networkLatencyTicks(),
                host.id(),
                host.nextSeq(),
                EventType.CLOUDLET_COMPLETE,
                PartitionRouter.BROKER_ENTITY_ID,
                cloudlet.id(),
                vmId
        )), outgoingRemote);

        Vm hostedVm = host.admittedVms().get(vmId);
        if (hostedVm != null && !activeMap.isEmpty()) {
            long newMips = Math.max(1L, hostedVm.requested().mips() / activeMap.size());
            rescheduleActiveCloudlets(host, activeMap, now, newMips, outgoingRemote);
        }
    }

    private void handleCloudletComplete(long cloudletId) {
        Cloudlet cloudlet = brokerCloudlets.get(cloudletId);
        if (cloudlet != null) {
            completedCloudlets++;
        }
    }

    private void advanceActiveCloudlets(Host host, Map<Long, Cloudlet> activeMap, long now) {
        for (Cloudlet active : activeMap.values()) {
            long executed = active.advanceWork(now);
            host.addExecutedMicroMi(executed);
        }
    }

    private void rescheduleActiveCloudlets(
            Host host,
            Map<Long, Cloudlet> activeMap,
            long now,
            long allocatedMips,
            List<RemoteEvent> outgoingRemote) {
        for (Cloudlet active : activeMap.values()) {
            active.updateAllocatedMips(allocatedMips);
            long version = active.bumpScheduleVersion();
            long finishTicks = SimUnits.computeExecutionTicksFromMicroMi(
                    active.remainingMicroMi(), allocatedMips);
            emit(RemoteEvent.plain(new Event(
                    now + finishTicks,
                    host.id(),
                    host.nextSeq(),
                    EventType.CLOUDLET_FINISH,
                    host.id(),
                    active.id(),
                    version
            )), outgoingRemote);
        }
    }

    /**
     * Result emitted by a partition after executing one time window.
     */
    public record WindowStepResult(
            boolean hasNextLocalEvent,
            long nextLocalEventTimeUs,
            List<RemoteEvent> outgoingRemoteEvents,
            long eventsProcessedInWindow,
            long lazyCancelledInWindow
    ) {
    }
}
