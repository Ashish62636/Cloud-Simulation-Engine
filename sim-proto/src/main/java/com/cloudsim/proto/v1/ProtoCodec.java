package com.cloudsim.proto.v1;

import com.cloudsim.core.Event;
import com.cloudsim.core.EventType;
import com.cloudsim.core.PartitionRouter;
import com.cloudsim.core.RunConfig;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.PartitionSummaryData;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.RemoteEvent.CloudletDispatch;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.partition.ScenarioSpec.CloudletInit;
import com.cloudsim.core.partition.ScenarioSpec.HostInit;
import com.cloudsim.core.partition.ScenarioSpec.VmInit;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * Stateless conversions between {@code sim-core} immutable types and {@code cloudsim.engine.v1}
 * Protobuf messages, plus batch chunking.
 */
public final class ProtoCodec {

    public static final int DEFAULT_CHUNK_SIZE = 10_000;

    private ProtoCodec() {
    }

    public static ResourceCapacityProto toProto(ResourceCapacity cap) {
        return ResourceCapacityProto.newBuilder()
                .setMips(cap.mips())
                .setCores(cap.cores())
                .setRamMb(cap.ramMb())
                .setBwMbps(cap.bwMbps())
                .setStorageMb(cap.storageMb())
                .build();
    }

    public static ResourceCapacity fromProto(ResourceCapacityProto proto) {
        return new ResourceCapacity(
                proto.getMips(),
                proto.getCores(),
                proto.getRamMb(),
                proto.getBwMbps(),
                proto.getStorageMb()
        );
    }

    public static EventTypeProto toProto(EventType type) {
        return switch (type) {
            case VM_CREATE -> EventTypeProto.EVENT_TYPE_VM_CREATE;
            case VM_PLACEMENT_REQUEST -> EventTypeProto.EVENT_TYPE_VM_PLACEMENT_REQUEST;
            case HOST_PLACEMENT_ACK -> EventTypeProto.EVENT_TYPE_HOST_PLACEMENT_ACK;
            case HOST_PLACEMENT_REJECT -> EventTypeProto.EVENT_TYPE_HOST_PLACEMENT_REJECT;
            case VM_DESTROY -> EventTypeProto.EVENT_TYPE_VM_DESTROY;
            case VM_RELEASE_ACK -> EventTypeProto.EVENT_TYPE_VM_RELEASE_ACK;
            case CLOUDLET_SUBMIT -> EventTypeProto.EVENT_TYPE_CLOUDLET_SUBMIT;
            case CLOUDLET_EXEC_REQUEST -> EventTypeProto.EVENT_TYPE_CLOUDLET_EXEC_REQUEST;
            case CLOUDLET_FINISH -> EventTypeProto.EVENT_TYPE_CLOUDLET_FINISH;
            case CLOUDLET_COMPLETE -> EventTypeProto.EVENT_TYPE_CLOUDLET_COMPLETE;
        };
    }

    public static EventType fromProto(EventTypeProto proto) {
        return switch (proto) {
            case EVENT_TYPE_VM_CREATE -> EventType.VM_CREATE;
            case EVENT_TYPE_VM_PLACEMENT_REQUEST -> EventType.VM_PLACEMENT_REQUEST;
            case EVENT_TYPE_HOST_PLACEMENT_ACK -> EventType.HOST_PLACEMENT_ACK;
            case EVENT_TYPE_HOST_PLACEMENT_REJECT -> EventType.HOST_PLACEMENT_REJECT;
            case EVENT_TYPE_VM_DESTROY -> EventType.VM_DESTROY;
            case EVENT_TYPE_VM_RELEASE_ACK -> EventType.VM_RELEASE_ACK;
            case EVENT_TYPE_CLOUDLET_SUBMIT -> EventType.CLOUDLET_SUBMIT;
            case EVENT_TYPE_CLOUDLET_EXEC_REQUEST -> EventType.CLOUDLET_EXEC_REQUEST;
            case EVENT_TYPE_CLOUDLET_FINISH -> EventType.CLOUDLET_FINISH;
            case EVENT_TYPE_CLOUDLET_COMPLETE -> EventType.CLOUDLET_COMPLETE;
            case EVENT_TYPE_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException("Unsupported EventTypeProto: " + proto);
        };
    }

    public static EventProto toProto(RemoteEvent remoteEvent) {
        Event e = remoteEvent.event();
        EventProto.Builder builder = EventProto.newBuilder()
                .setTimestampUs(e.timestampUs())
                .setSourceEntityId(e.sourceEntityId())
                .setPerEntitySeq(e.perEntitySeq())
                .setType(toProto(e.type()))
                .setTargetEntityId(e.targetEntityId())
                .setPayloadId(e.payloadId())
                .setPayloadValue(e.payloadValue());

        if (remoteEvent.vmRequested() != null) {
            builder.setVmPayload(VmPayloadProto.newBuilder()
                    .setRequested(toProto(remoteEvent.vmRequested()))
                    .build());
        } else if (remoteEvent.cloudletDispatch() != null) {
            CloudletDispatch d = remoteEvent.cloudletDispatch();
            builder.setCloudletPayload(CloudletPayloadProto.newBuilder()
                    .setLengthMi(d.lengthMi())
                    .setRequiredPes(d.requiredPes())
                    .setSubmittedAtUs(d.submittedAtUs())
                    .setQueuedAtUs(d.queuedAtUs())
                    .build());
        }
        return builder.build();
    }

    public static EventProto toProto(Event event) {
        return toProto(RemoteEvent.plain(event));
    }

    public static RemoteEvent fromProto(EventProto proto) {
        Event event = new Event(
                proto.getTimestampUs(),
                proto.getSourceEntityId(),
                proto.getPerEntitySeq(),
                fromProto(proto.getType()),
                proto.getTargetEntityId(),
                proto.getPayloadId(),
                proto.getPayloadValue()
        );
        return switch (proto.getAttachmentCase()) {
            case VM_PAYLOAD -> RemoteEvent.withVm(event, fromProto(proto.getVmPayload().getRequested()));
            case CLOUDLET_PAYLOAD -> {
                CloudletPayloadProto cp = proto.getCloudletPayload();
                yield RemoteEvent.withCloudlet(event, new CloudletDispatch(
                        cp.getLengthMi(),
                        cp.getRequiredPes(),
                        cp.getSubmittedAtUs(),
                        cp.getQueuedAtUs()
                ));
            }
            case ATTACHMENT_NOT_SET -> RemoteEvent.plain(event);
        };
    }

    public static AssignPartition toAssignPartition(
            String runId,
            int partitionId,
            RunConfig config,
            ScenarioSpec scenario,
            VmAllocationPolicyType vmPolicy,
            CloudletSchedulerType cloudletScheduler) {

        AssignPartition.Builder builder = AssignPartition.newBuilder()
                .setRunId(runId)
                .setPartitionId(partitionId)
                .setWorkerCount(config.workerCount())
                .setRunSeed(config.runSeed())
                .setNetworkLatencyTicks(config.networkLatencyTicks())
                .setLookaheadTicks(config.networkLatencyTicks())
                .setCaptureFullEventLog(config.captureFullEventLog())
                .setVmAllocationPolicy(vmPolicy.name())
                .setCloudletScheduler(cloudletScheduler.name());

        WorkloadSpec workload = scenario.workloadSpec();
        if (workload != null) {
            builder.setWorkloadSpec(toProto(workload));
            return builder.build();
        }

        for (HostInit h : scenario.hosts()) {
            builder.addHosts(HostInitProto.newBuilder()
                    .setId(h.id())
                    .setName(h.name())
                    .setCapacity(toProto(h.capacity()))
                    .build());
        }
        for (VmInit v : scenario.vms()) {
            builder.addVms(VmInitProto.newBuilder()
                    .setId(v.id())
                    .setName(v.name())
                    .setRequested(toProto(v.requested()))
                    .setSubmitAtUs(v.submitAtUs())
                    .build());
        }
        for (CloudletInit c : scenario.cloudlets()) {
            builder.addCloudlets(CloudletInitProto.newBuilder()
                    .setId(c.id())
                    .setName(c.name())
                    .setLengthMi(c.lengthMi())
                    .setRequiredPes(c.requiredPes())
                    .setSubmitAtUs(c.submitAtUs())
                    .build());
        }
        return builder.build();
    }

    public static ScenarioSpec scenarioFromAssign(AssignPartition msg) {
        if (msg.hasWorkloadSpec()) {
            WorkloadSpec spec = fromProto(msg.getWorkloadSpec());
            if (msg.getWorkerCount() >= 2 && msg.getPartitionId() != PartitionRouter.partitionForBroker()) {
                return ScenarioSpec.hostsOnlyFromWorkload(msg.getRunSeed(), spec);
            }
            return ScenarioSpec.fromWorkload(msg.getRunSeed(), spec);
        }
        List<HostInit> hosts = new ArrayList<>(msg.getHostsCount());
        for (HostInitProto h : msg.getHostsList()) {
            hosts.add(new HostInit(h.getId(), h.getName(), fromProto(h.getCapacity())));
        }
        List<VmInit> vms = new ArrayList<>(msg.getVmsCount());
        for (VmInitProto v : msg.getVmsList()) {
            vms.add(new VmInit(v.getId(), v.getName(), fromProto(v.getRequested()), v.getSubmitAtUs()));
        }
        List<CloudletInit> cloudlets = new ArrayList<>(msg.getCloudletsCount());
        for (CloudletInitProto c : msg.getCloudletsList()) {
            cloudlets.add(new CloudletInit(
                    c.getId(), c.getName(), c.getLengthMi(), c.getRequiredPes(), c.getSubmitAtUs()));
        }
        return new ScenarioSpec(hosts, vms, cloudlets);
    }

    public static WorkloadSpecProto toProto(WorkloadSpec spec) {
        return WorkloadSpecProto.newBuilder()
                .setHostCount(spec.hostCount())
                .setHostCapacity(toProto(spec.hostCapacity()))
                .setVmCount(spec.vmCount())
                .setVmCapacity(toProto(spec.vmCapacity()))
                .setCloudletCount(spec.cloudletCount())
                .setFirstCloudletAtUs(spec.firstCloudletAtUs())
                .setMeanInterArrivalUs(spec.meanInterArrivalUs())
                .setMinCloudletLengthMi(spec.minCloudletLengthMi())
                .setMaxCloudletLengthMi(spec.maxCloudletLengthMi())
                .setCloudletPes(spec.cloudletPes())
                .build();
    }

    public static WorkloadSpec fromProto(WorkloadSpecProto proto) {
        return new WorkloadSpec(
                proto.getHostCount(),
                fromProto(proto.getHostCapacity()),
                proto.getVmCount(),
                fromProto(proto.getVmCapacity()),
                proto.getCloudletCount(),
                proto.getFirstCloudletAtUs(),
                proto.getMeanInterArrivalUs(),
                proto.getMinCloudletLengthMi(),
                proto.getMaxCloudletLengthMi(),
                proto.getCloudletPes()
        );
    }

    public static RunConfig runConfigFromAssign(AssignPartition msg) {
        return new RunConfig(
                msg.getRunSeed(),
                msg.getWorkerCount(),
                msg.getNetworkLatencyTicks(),
                msg.getCaptureFullEventLog()
        );
    }

    public static PartitionSummary toProto(PartitionSummaryData summary, String runId) {
        PartitionSummary.Builder builder = PartitionSummary.newBuilder()
                .setRunId(runId)
                .setPartitionId(summary.partitionId())
                .setEventCount(summary.eventCount())
                .setEventHashXor(summary.eventHashXor())
                .setEventHashSum(summary.eventHashSum())
                .setEntityCount(summary.entityCount())
                .setStateHashXor(summary.stateHashXor())
                .setStateHashSum(summary.stateHashSum())
                .setLazyCancelledEvents(summary.lazyCancelledEvents())
                .setPlacedVms(summary.placedVms())
                .setRejectedVms(summary.rejectedVms())
                .setCompletedCloudlets(summary.completedCloudlets())
                .setTotalExecutedMicroMi(summary.totalExecutedMicroMi())
                .setTotalWaitUs(summary.totalWaitUs())
                .setStartedCloudlets(summary.startedCloudlets())
                .setMaxClockUs(summary.maxClockUs());

        for (Event e : summary.debugExecutedEvents()) {
            builder.addDebugExecutedEvents(toProto(e));
        }
        return builder.build();
    }

    public static PartitionSummaryData fromProto(PartitionSummary proto) {
        List<Event> debugEvents = new ArrayList<>(proto.getDebugExecutedEventsCount());
        for (EventProto ep : proto.getDebugExecutedEventsList()) {
            debugEvents.add(fromProto(ep).event());
        }
        return new PartitionSummaryData(
                proto.getPartitionId(),
                proto.getEventCount(),
                proto.getEventHashXor(),
                proto.getEventHashSum(),
                proto.getEntityCount(),
                proto.getStateHashXor(),
                proto.getStateHashSum(),
                proto.getLazyCancelledEvents(),
                proto.getPlacedVms(),
                proto.getRejectedVms(),
                proto.getCompletedCloudlets(),
                proto.getTotalExecutedMicroMi(),
                proto.getTotalWaitUs(),
                proto.getStartedCloudlets(),
                proto.getMaxClockUs(),
                debugEvents
        );
    }

    /**
     * Splits a list into non-empty chunks (always returning at least one empty chunk for an empty input).
     */
    public static <T> List<List<T>> chunkList(List<T> items, int chunkSize) {
        if (chunkSize < 1) {
            throw new IllegalArgumentException("chunkSize must be >= 1, got " + chunkSize);
        }
        if (items.isEmpty()) {
            return List.of(List.of());
        }
        List<List<T>> chunks = new ArrayList<>((items.size() + chunkSize - 1) / chunkSize);
        for (int i = 0; i < items.size(); i += chunkSize) {
            chunks.add(items.subList(i, Math.min(i + chunkSize, items.size())));
        }
        return chunks;
    }
}
