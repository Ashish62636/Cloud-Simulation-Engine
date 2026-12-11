package com.cloudsim.core.partition;

import com.cloudsim.core.Event;
import com.cloudsim.core.SimulationSignature;
import com.cloudsim.core.engine.SimulationStats;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;

/**
 * Per-partition end-of-run statistics and commutative hash components.
 */
public record PartitionSummaryData(
        int partitionId,
        long eventCount,
        long eventHashXor,
        long eventHashSum,
        long entityCount,
        long stateHashXor,
        long stateHashSum,
        long lazyCancelledEvents,
        int placedVms,
        int rejectedVms,
        int completedCloudlets,
        long totalExecutedMicroMi,
        long totalWaitUs,
        int startedCloudlets,
        long maxClockUs,
        List<Event> debugExecutedEvents
) {

    public PartitionSummaryData {
        debugExecutedEvents = debugExecutedEvents == null ? List.of() : List.copyOf(debugExecutedEvents);
    }

    /**
     * Merges summaries from all partitions into global {@link SimulationStats}.
     */
    public static SimulationStats aggregate(
            ScenarioSpec scenario,
            List<PartitionSummaryData> summaries,
            boolean captureFullEventLog) {

        long eventCount = 0L;
        long eventHashXor = 0L;
        long eventHashSum = 0L;
        long entityCount = 0L;
        long stateHashXor = 0L;
        long stateHashSum = 0L;
        long lazyCancelled = 0L;
        int placedVms = 0;
        int rejectedVms = 0;
        int completedCloudlets = 0;
        long totalExecutedMicroMi = 0L;
        long totalWaitUs = 0L;
        int startedCloudlets = 0;
        long makespanUs = 0L;
        List<Event> allDebugEvents = captureFullEventLog ? new ArrayList<>() : null;

        for (PartitionSummaryData s : summaries) {
            eventCount += s.eventCount();
            eventHashXor ^= s.eventHashXor();
            eventHashSum += s.eventHashSum();
            entityCount += s.entityCount();
            stateHashXor ^= s.stateHashXor();
            stateHashSum += s.stateHashSum();
            lazyCancelled += s.lazyCancelledEvents();
            placedVms += s.placedVms();
            rejectedVms += s.rejectedVms();
            completedCloudlets += s.completedCloudlets();
            totalExecutedMicroMi += s.totalExecutedMicroMi();
            totalWaitUs += s.totalWaitUs();
            startedCloudlets += s.startedCloudlets();
            if (s.maxClockUs() > makespanUs) {
                makespanUs = s.maxClockUs();
            }
            if (allDebugEvents != null) {
                allDebugEvents.addAll(s.debugExecutedEvents());
            }
        }

        double avgWait = startedCloudlets == 0 ? 0.0 : (double) totalWaitUs / startedCloudlets;
        long totalHostMips = scenario.totalHostMips();
        double utilization = 0.0;
        if (makespanUs > 0L && totalHostMips > 0L) {
            double capacityMicroMi = (double) totalHostMips * (double) makespanUs;
            utilization = Math.min(1.0, totalExecutedMicroMi / capacityMicroMi);
        }

        String sha256 = null;
        if (allDebugEvents != null) {
            Collections.sort(allDebugEvents);
            sha256 = computeFullLogSha256(allDebugEvents);
        }

        SimulationSignature signature = new SimulationSignature(
                eventCount,
                eventHashXor,
                eventHashSum,
                entityCount,
                stateHashXor,
                stateHashSum,
                sha256
        );

        return new SimulationStats(
                makespanUs,
                eventCount,
                lazyCancelled,
                scenario.vms().size(),
                placedVms,
                rejectedVms,
                scenario.cloudlets().size(),
                completedCloudlets,
                avgWait,
                utilization,
                signature
        );
    }

    public static String computeFullLogSha256(List<Event> sortedEvents) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            ByteBuffer buf = ByteBuffer.allocate(Long.BYTES * 6 + Integer.BYTES);
            for (Event e : sortedEvents) {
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
