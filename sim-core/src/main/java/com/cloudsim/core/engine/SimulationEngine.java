package com.cloudsim.core.engine;

import com.cloudsim.core.EntityRegistry;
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
import com.cloudsim.core.scheduler.CloudletScheduler;
import com.cloudsim.core.scheduler.CloudletScheduler.VmView;
import com.cloudsim.core.scheduler.FirstFitCloudletScheduler;
import com.cloudsim.core.scheduler.FirstFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.VmAllocationPolicy;
import com.cloudsim.core.scheduler.VmAllocationPolicy.HostView;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.TreeMap;

/**
 * Single-threaded deterministic discrete-event simulation engine implementing the Broker LP
 * and Host execution model.
 */
public final class SimulationEngine {

    private final RunConfig config;
    private final EntityRegistry entityRegistry = new EntityRegistry();
    private final SimClock clock = new SimClock();
    private final PriorityQueue<Event> eventQueue = new PriorityQueue<>();

    private final TreeMap<Long, Host> hosts = new TreeMap<>();
    private final TreeMap<Long, ResourceCapacity> brokerHostShadows = new TreeMap<>();
    private final TreeMap<Long, Vm> vms = new TreeMap<>();
    private final TreeMap<Long, Cloudlet> cloudlets = new TreeMap<>();
    private final Deque<Long> waitingCloudletIds = new ArrayDeque<>();

    private final VmAllocationPolicy vmAllocationPolicy;
    private final CloudletScheduler cloudletScheduler;

    private final SimulationSignature.Accumulator signatureAccumulator =
            new SimulationSignature.Accumulator();
    private final List<Event> debugEventLog;

    private long brokerSeq;
    private long totalEventsProcessed;
    private long lazyCancelledEvents;
    private int placedVms;
    private int rejectedVms;
    private int completedCloudlets;

    public SimulationEngine(RunConfig config) {
        this(config, new FirstFitVmAllocationPolicy(), new FirstFitCloudletScheduler());
    }

    public SimulationEngine(
            RunConfig config,
            VmAllocationPolicy vmAllocationPolicy,
            CloudletScheduler cloudletScheduler) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.vmAllocationPolicy =
                Objects.requireNonNull(vmAllocationPolicy, "vmAllocationPolicy must not be null");
        this.cloudletScheduler =
                Objects.requireNonNull(cloudletScheduler, "cloudletScheduler must not be null");
        this.debugEventLog = config.captureFullEventLog() ? new ArrayList<>() : null;
    }

    public RunConfig config() {
        return config;
    }

    public SimClock clock() {
        return clock;
    }

    public EntityRegistry entityRegistry() {
        return entityRegistry;
    }

    public Map<Long, Host> hosts() {
        return hosts;
    }

    public Map<Long, Vm> vms() {
        return vms;
    }

    public Map<Long, Cloudlet> cloudlets() {
        return cloudlets;
    }

    /**
     * Registers a physical Host before simulation starts.
     */
    public Host addHost(String name, ResourceCapacity capacity) {
        long id = entityRegistry.register(name);
        Host host = new Host(id, capacity);
        hosts.put(id, host);
        brokerHostShadows.put(id, capacity);
        return host;
    }

    /**
     * Schedules a VM creation event at {@code submitAtUs}.
     */
    public Vm submitVm(String name, ResourceCapacity requested, long submitAtUs) {
        long id = entityRegistry.register(name);
        Vm vm = new Vm(id, requested, submitAtUs);
        vms.put(id, vm);
        enqueue(new Event(
                submitAtUs,
                PartitionRouter.BROKER_ENTITY_ID,
                brokerSeq++,
                EventType.VM_CREATE,
                PartitionRouter.BROKER_ENTITY_ID,
                id,
                0L
        ));
        return vm;
    }

    /**
     * Schedules a VM destruction event via the Broker LP.
     */
    public void scheduleVmDestroy(long vmId, long destroyAtUs) {
        if (!vms.containsKey(vmId)) {
            throw new IllegalArgumentException("Unknown VM id: " + vmId);
        }
        enqueue(new Event(
                destroyAtUs,
                PartitionRouter.BROKER_ENTITY_ID,
                brokerSeq++,
                EventType.VM_DESTROY,
                PartitionRouter.BROKER_ENTITY_ID,
                vmId,
                0L
        ));
    }

    /**
     * Schedules a Cloudlet submission event at {@code submitAtUs}.
     */
    public Cloudlet submitCloudlet(String name, long lengthMi, int requiredPes, long submitAtUs) {
        long id = entityRegistry.register(name);
        Cloudlet cloudlet = new Cloudlet(id, lengthMi, requiredPes, submitAtUs);
        cloudlets.put(id, cloudlet);
        enqueue(new Event(
                submitAtUs,
                PartitionRouter.BROKER_ENTITY_ID,
                brokerSeq++,
                EventType.CLOUDLET_SUBMIT,
                PartitionRouter.BROKER_ENTITY_ID,
                id,
                0L
        ));
        return cloudlet;
    }

    /**
     * Executes the discrete-event loop until the priority queue is empty.
     */
    public SimulationStats run() {
        while (!eventQueue.isEmpty()) {
            Event event = eventQueue.poll();
            clock.advanceTo(event.timestampUs());

            if (isLazyCancelled(event)) {
                lazyCancelledEvents++;
                continue;
            }

            totalEventsProcessed++;
            signatureAccumulator.recordEvent(event);
            if (debugEventLog != null) {
                debugEventLog.add(event);
            }

            dispatch(event);
        }

        return buildStats();
    }

    private void enqueue(Event event) {
        eventQueue.add(event);
    }

    private boolean isLazyCancelled(Event event) {
        if (event.type() != EventType.CLOUDLET_FINISH) {
            return false;
        }
        Cloudlet cloudlet = cloudlets.get(event.payloadId());
        return cloudlet == null
                || cloudlet.state() != CloudletState.EXECUTING
                || cloudlet.scheduleVersion() != event.payloadValue();
    }

    private void dispatch(Event event) {
        long now = event.timestampUs();
        switch (event.type()) {
            case VM_CREATE -> handleVmCreate(now, event.payloadId());
            case VM_PLACEMENT_REQUEST -> handleVmPlacementRequest(now, event.targetEntityId(), event.payloadId());
            case HOST_PLACEMENT_ACK -> handleHostPlacementAck(now, event.payloadId());
            case HOST_PLACEMENT_REJECT -> handleHostPlacementReject(now, event.payloadId());
            case VM_DESTROY -> handleVmDestroy(now, event.targetEntityId(), event.payloadId());
            case VM_RELEASE_ACK -> handleVmReleaseAck(event.payloadId(), event.payloadValue());
            case CLOUDLET_SUBMIT -> handleCloudletSubmit(now, event.payloadId());
            case CLOUDLET_EXEC_REQUEST ->
                    handleCloudletExecRequest(now, event.targetEntityId(), event.payloadId(), event.payloadValue());
            case CLOUDLET_FINISH -> handleCloudletFinish(now, event.targetEntityId(), event.payloadId());
            case CLOUDLET_COMPLETE -> handleCloudletComplete(event.payloadId());
        }
    }

    private void handleVmCreate(long now, long vmId) {
        Vm vm = vms.get(vmId);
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

        enqueue(new Event(
                now + config.networkLatencyTicks(),
                PartitionRouter.BROKER_ENTITY_ID,
                brokerSeq++,
                EventType.VM_PLACEMENT_REQUEST,
                hostId,
                vmId,
                0L
        ));
    }

    private void handleVmPlacementRequest(long now, long hostId, long vmId) {
        Host host = hosts.get(hostId);
        Vm vm = vms.get(vmId);
        boolean admitted = host != null && vm != null && host.tryAdmitVm(vm);
        EventType replyType = admitted ? EventType.HOST_PLACEMENT_ACK : EventType.HOST_PLACEMENT_REJECT;
        long sourceId = host != null ? host.id() : hostId;
        long seq = host != null ? host.nextSeq() : 0L;

        enqueue(new Event(
                now + config.networkLatencyTicks(),
                sourceId,
                seq,
                replyType,
                PartitionRouter.BROKER_ENTITY_ID,
                vmId,
                hostId
        ));
    }

    private void handleHostPlacementAck(long now, long vmId) {
        Vm vm = vms.get(vmId);
        if (vm.state() == VmState.DESTROYED) {
            return;
        }
        vm.markRunning(now);
        placedVms++;
        dispatchWaitingCloudlets(now);
    }

    private void handleHostPlacementReject(long now, long vmId) {
        Vm vm = vms.get(vmId);
        long hostId = vm.hostId();
        if (hostId >= 1L && brokerHostShadows.containsKey(hostId)) {
            brokerHostShadows.put(hostId, brokerHostShadows.get(hostId).add(vm.requested()));
        }
        vm.markRejected(now);
        rejectedVms++;
    }

    private void handleVmDestroy(long now, long targetEntityId, long vmId) {
        Vm vm = vms.get(vmId);
        if (vm == null) {
            return;
        }
        if (targetEntityId == PartitionRouter.BROKER_ENTITY_ID) {
            long hostId = vm.hostId();
            if (vm.state() == VmState.PLACED || vm.state() == VmState.RUNNING) {
                vm.markDestroyed(now);
                if (hostId >= 1L) {
                    enqueue(new Event(
                            now + config.networkLatencyTicks(),
                            PartitionRouter.BROKER_ENTITY_ID,
                            brokerSeq++,
                            EventType.VM_DESTROY,
                            hostId,
                            vmId,
                            0L
                    ));
                }
            }
            return;
        }
        Host host = hosts.get(targetEntityId);
        if (host != null && host.releaseVm(vmId)) {
            enqueue(new Event(
                    now + config.networkLatencyTicks(),
                    host.id(),
                    host.nextSeq(),
                    EventType.VM_RELEASE_ACK,
                    PartitionRouter.BROKER_ENTITY_ID,
                    vmId,
                    host.id()
            ));
        }
    }

    private void handleVmReleaseAck(long vmId, long hostId) {
        Vm vm = vms.get(vmId);
        if (vm != null && brokerHostShadows.containsKey(hostId)) {
            brokerHostShadows.put(hostId, brokerHostShadows.get(hostId).add(vm.requested()));
        }
    }

    private void handleCloudletSubmit(long now, long cloudletId) {
        Cloudlet cloudlet = cloudlets.get(cloudletId);
        if (!tryDispatchCloudlet(now, cloudlet)) {
            waitingCloudletIds.addLast(cloudletId);
        }
    }

    private void dispatchWaitingCloudlets(long now) {
        if (waitingCloudletIds.isEmpty()) {
            return;
        }
        int remaining = waitingCloudletIds.size();
        for (int i = 0; i < remaining; i++) {
            long cloudletId = waitingCloudletIds.pollFirst();
            Cloudlet cloudlet = cloudlets.get(cloudletId);
            if (!tryDispatchCloudlet(now, cloudlet)) {
                waitingCloudletIds.addLast(cloudletId);
            }
        }
    }

    private boolean tryDispatchCloudlet(long now, Cloudlet cloudlet) {
        List<VmView> runningVms = collectRunningVms();
        Optional<VmView> selected = cloudletScheduler.selectVm(cloudlet.requiredPes(), runningVms);
        if (selected.isEmpty()) {
            return false;
        }
        VmView vmView = selected.get();
        cloudlet.markQueued(vmView.vmId(), vmView.hostId(), now);
        enqueue(new Event(
                now + config.networkLatencyTicks(),
                PartitionRouter.BROKER_ENTITY_ID,
                brokerSeq++,
                EventType.CLOUDLET_EXEC_REQUEST,
                vmView.hostId(),
                cloudlet.id(),
                vmView.vmId()
        ));
        return true;
    }

    private List<VmView> collectRunningVms() {
        List<VmView> result = new ArrayList<>();
        for (Vm vm : vms.values()) {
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

    private void handleCloudletExecRequest(long now, long hostId, long cloudletId, long vmId) {
        Host host = hosts.get(hostId);
        Cloudlet cloudlet = cloudlets.get(cloudletId);
        if (host == null || cloudlet == null) {
            return;
        }
        Vm hostedVm = host.admittedVms().get(vmId);
        Map<Long, Cloudlet> activeMap = host.activeCloudletsOnVm(vmId);
        if (hostedVm == null || activeMap == null) {
            return;
        }

        advanceActiveCloudlets(host, activeMap, now);

        activeMap.put(cloudlet.id(), cloudlet);
        long allocatedMips = Math.max(1L, hostedVm.requested().mips() / activeMap.size());
        cloudlet.startExecution(now, allocatedMips);

        rescheduleActiveCloudlets(host, activeMap, now, allocatedMips);
    }

    private void handleCloudletFinish(long now, long hostId, long cloudletId) {
        Host host = hosts.get(hostId);
        Cloudlet cloudlet = cloudlets.get(cloudletId);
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

        enqueue(new Event(
                now + config.networkLatencyTicks(),
                host.id(),
                host.nextSeq(),
                EventType.CLOUDLET_COMPLETE,
                PartitionRouter.BROKER_ENTITY_ID,
                cloudlet.id(),
                vmId
        ));

        Vm hostedVm = host.admittedVms().get(vmId);
        if (hostedVm != null && !activeMap.isEmpty()) {
            long newMips = Math.max(1L, hostedVm.requested().mips() / activeMap.size());
            rescheduleActiveCloudlets(host, activeMap, now, newMips);
        }
    }

    private void handleCloudletComplete(long cloudletId) {
        Cloudlet cloudlet = cloudlets.get(cloudletId);
        if (cloudlet != null && cloudlet.state() == CloudletState.DONE) {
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
            long allocatedMips) {
        for (Cloudlet active : activeMap.values()) {
            active.updateAllocatedMips(allocatedMips);
            long version = active.bumpScheduleVersion();
            long finishTicks = SimUnits.computeExecutionTicksFromMicroMi(
                    active.remainingMicroMi(), allocatedMips);
            enqueue(new Event(
                    now + finishTicks,
                    host.id(),
                    host.nextSeq(),
                    EventType.CLOUDLET_FINISH,
                    host.id(),
                    active.id(),
                    version
            ));
        }
    }

    private SimulationStats buildStats() {
        long makespanUs = clock.now();
        long totalHostMips = 0L;
        long totalExecutedMicroMi = 0L;

        for (Host host : hosts.values()) {
            signatureAccumulator.recordEntityStateHash(host.stateHash());
            totalHostMips += host.totalCapacity().mips();
            totalExecutedMicroMi += host.totalExecutedMicroMi();
        }
        for (Vm vm : vms.values()) {
            signatureAccumulator.recordEntityStateHash(vm.stateHash());
        }

        long totalWaitUs = 0L;
        int startedCount = 0;
        for (Cloudlet cloudlet : cloudlets.values()) {
            signatureAccumulator.recordEntityStateHash(cloudlet.stateHash());
            if (cloudlet.startedAtUs() >= 0L) {
                totalWaitUs += cloudlet.waitTimeUs();
                startedCount++;
            }
        }

        double avgWait = startedCount == 0 ? 0.0 : (double) totalWaitUs / startedCount;
        double utilization = 0.0;
        if (makespanUs > 0L && totalHostMips > 0L) {
            double capacityMicroMi = (double) totalHostMips * (double) makespanUs;
            utilization = Math.min(1.0, totalExecutedMicroMi / capacityMicroMi);
        }

        String sha256 = debugEventLog == null ? null : computeFullLogSha256(debugEventLog);
        SimulationSignature signature = signatureAccumulator.build(sha256);

        return new SimulationStats(
                makespanUs,
                totalEventsProcessed,
                lazyCancelledEvents,
                vms.size(),
                placedVms,
                rejectedVms,
                cloudlets.size(),
                completedCloudlets,
                avgWait,
                utilization,
                signature
        );
    }

    private static String computeFullLogSha256(List<Event> events) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            ByteBuffer buf = ByteBuffer.allocate(Long.BYTES * 6 + Integer.BYTES);
            for (Event e : events) {
                buf.clear();
                buf.putLong(e.timestampUs());
                buf.putLong(e.sourceEntityId());
                buf.putLong(e.perEntitySeq());
                buf.putInt(e.type().ordinal());
                buf.putLong(e.targetEntityId());
                buf.putLong(e.payloadId());
                buf.putLong(e.payloadValue());
                digest.update(buf.array());
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
