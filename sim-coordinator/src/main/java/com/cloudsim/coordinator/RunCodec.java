package com.cloudsim.coordinator;

import com.cloudsim.core.SimulationSignature;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.proto.v1.AssignPartition;
import com.cloudsim.proto.v1.ProtoCodec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Base64;

/**
 * Compact binary/Base64 serialization for {@link RunRequest} and {@link SimulationStats}
 * backed by {@link ProtoCodec}.
 */
public final class RunCodec {

    private RunCodec() {
    }

    public static String encodeRunRequest(RunRequest req) {
        try {
            AssignPartition assign = ProtoCodec.toAssignPartition(
                    req.runId(),
                    0,
                    req.config(),
                    req.scenario(),
                    req.vmPolicy(),
                    req.cloudletScheduler());
            byte[] protoBytes = assign.toByteArray();
            ByteArrayOutputStream baos = new ByteArrayOutputStream(protoBytes.length + 24);
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(req.windowTimeoutMs());
            dos.writeLong(req.checkpointIntervalWindows());
            dos.writeInt(req.maxRecoveryAttempts());
            dos.writeInt(protoBytes.length);
            dos.write(protoBytes);
            dos.flush();
            return Base64.getEncoder().encodeToString(baos.toByteArray());
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to encode RunRequest " + req.runId(), ex);
        }
    }

    public static RunRequest decodeRunRequest(String base64) {
        try {
            byte[] raw = Base64.getDecoder().decode(base64);
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(raw));
            long windowTimeoutMs = dis.readLong();
            long checkpointIntervalWindows = dis.readLong();
            int maxRecoveryAttempts = dis.readInt();
            int protoLen = dis.readInt();
            byte[] protoBytes = dis.readNBytes(protoLen);
            AssignPartition assign = AssignPartition.parseFrom(protoBytes);
            return new RunRequest(
                    assign.getRunId(),
                    ProtoCodec.runConfigFromAssign(assign),
                    ProtoCodec.scenarioFromAssign(assign),
                    VmAllocationPolicyType.valueOf(assign.getVmAllocationPolicy()),
                    CloudletSchedulerType.valueOf(assign.getCloudletScheduler()),
                    windowTimeoutMs,
                    checkpointIntervalWindows,
                    maxRecoveryAttempts
            );
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to decode RunRequest", ex);
        }
    }

    public static String encodeStats(SimulationStats stats) {
        if (stats == null) {
            return "";
        }
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(160);
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeLong(stats.makespanUs());
            dos.writeLong(stats.totalEventsProcessed());
            dos.writeLong(stats.lazyCancelledEvents());
            dos.writeInt(stats.requestedVms());
            dos.writeInt(stats.placedVms());
            dos.writeInt(stats.rejectedVms());
            dos.writeInt(stats.submittedCloudlets());
            dos.writeInt(stats.completedCloudlets());
            dos.writeDouble(stats.averageWaitTimeUs());
            dos.writeDouble(stats.cpuUtilization());
            SimulationSignature sig = stats.signature();
            dos.writeLong(sig.eventCount());
            dos.writeLong(sig.eventHashXor());
            dos.writeLong(sig.eventHashSum());
            dos.writeLong(sig.entityCount());
            dos.writeLong(sig.stateHashXor());
            dos.writeLong(sig.stateHashSum());
            dos.writeUTF(sig.debugFullLogSha256() == null ? "" : sig.debugFullLogSha256());
            dos.flush();
            return Base64.getEncoder().encodeToString(baos.toByteArray());
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to encode SimulationStats", ex);
        }
    }

    public static SimulationStats decodeStats(String base64) {
        if (base64 == null || base64.isBlank()) {
            return null;
        }
        try {
            byte[] raw = Base64.getDecoder().decode(base64);
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(raw));
            long makespanUs = dis.readLong();
            long totalEventsProcessed = dis.readLong();
            long lazyCancelledEvents = dis.readLong();
            int requestedVms = dis.readInt();
            int placedVms = dis.readInt();
            int rejectedVms = dis.readInt();
            int submittedCloudlets = dis.readInt();
            int completedCloudlets = dis.readInt();
            double averageWaitTimeUs = dis.readDouble();
            double cpuUtilization = dis.readDouble();
            long eventCount = dis.readLong();
            long eventHashXor = dis.readLong();
            long eventHashSum = dis.readLong();
            long entityCount = dis.readLong();
            long stateHashXor = dis.readLong();
            long stateHashSum = dis.readLong();
            String sha = dis.readUTF();
            SimulationSignature sig = new SimulationSignature(
                    eventCount, eventHashXor, eventHashSum, entityCount, stateHashXor, stateHashSum,
                    sha.isEmpty() ? null : sha);
            return new SimulationStats(
                    makespanUs,
                    totalEventsProcessed,
                    lazyCancelledEvents,
                    requestedVms,
                    placedVms,
                    rejectedVms,
                    submittedCloudlets,
                    completedCloudlets,
                    averageWaitTimeUs,
                    cpuUtilization,
                    sig
            );
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to decode SimulationStats", ex);
        }
    }
}
