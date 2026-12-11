package com.cloudsim.core.partition;

import com.cloudsim.core.Event;
import com.cloudsim.core.model.Cloudlet;
import com.cloudsim.core.model.Host;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.model.Vm;

import java.util.List;
import java.util.Map;

/**
 * Complete deterministic state snapshot of one {@link PartitionExecutor} captured at a
 * window boundary for atomic checkpointing and rollback recovery.
 */
public record PartitionSnapshot(
        long windowId,
        int partitionId,
        long clockTickUs,
        List<RemoteEvent> localQueueEvents,
        Map<Long, ResourceCapacity> brokerHostShadows,
        List<Vm.Snapshot> brokerVms,
        List<Cloudlet.Snapshot> brokerCloudlets,
        List<Long> dispatchedCloudletIds,
        List<Long> waitingCloudletIds,
        long brokerSeq,
        int placedVms,
        int rejectedVms,
        int completedCloudlets,
        int roundRobinNextIndex,
        List<Host.Snapshot> localHosts,
        List<Cloudlet.Snapshot> hostCloudlets,
        long eventCount,
        long eventHashXor,
        long eventHashSum,
        long totalEventsProcessed,
        long lazyCancelledEvents,
        List<Event> debugExecutedEvents
) {
}
