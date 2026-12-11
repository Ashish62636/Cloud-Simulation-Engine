package com.cloudsim.checkpoint;

import com.cloudsim.core.Event;
import com.cloudsim.core.EventType;
import com.cloudsim.core.model.Cloudlet;
import com.cloudsim.core.model.CloudletState;
import com.cloudsim.core.model.Host;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.model.Vm;
import com.cloudsim.core.model.VmState;
import com.cloudsim.core.partition.PartitionSnapshot;
import com.cloudsim.core.partition.RemoteEvent;
import com.cloudsim.core.partition.RemoteEvent.CloudletDispatch;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Deterministic binary codec for worker {@link PartitionSnapshot} and
 * {@link CoordinatorCheckpoint} files.
 */
public final class CheckpointCodec {

    private static final int MAGIC_WORKER = 0x43535731; // "CSW1"
    private static final int MAGIC_COORDINATOR = 0x43534331; // "CSC1"

    private CheckpointCodec() {
    }

    public static void writeWorkerSnapshot(OutputStream out, PartitionSnapshot snap) throws IOException {
        DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(out));
        dos.writeInt(MAGIC_WORKER);
        dos.writeLong(snap.windowId());
        dos.writeInt(snap.partitionId());
        dos.writeLong(snap.clockTickUs());

        writeRemoteEvents(dos, snap.localQueueEvents());

        dos.writeInt(snap.brokerHostShadows().size());
        for (Map.Entry<Long, ResourceCapacity> e : snap.brokerHostShadows().entrySet()) {
            dos.writeLong(e.getKey());
            writeCapacity(dos, e.getValue());
        }

        dos.writeInt(snap.brokerVms().size());
        for (Vm.Snapshot vs : snap.brokerVms()) {
            writeVmSnapshot(dos, vs);
        }

        dos.writeInt(snap.brokerCloudlets().size());
        for (Cloudlet.Snapshot cs : snap.brokerCloudlets()) {
            writeCloudletSnapshot(dos, cs);
        }

        writeLongList(dos, snap.dispatchedCloudletIds());
        writeLongList(dos, snap.waitingCloudletIds());
        dos.writeLong(snap.brokerSeq());
        dos.writeInt(snap.placedVms());
        dos.writeInt(snap.rejectedVms());
        dos.writeInt(snap.completedCloudlets());
        dos.writeInt(snap.roundRobinNextIndex());

        dos.writeInt(snap.localHosts().size());
        for (Host.Snapshot hs : snap.localHosts()) {
            writeHostSnapshot(dos, hs);
        }

        dos.writeInt(snap.hostCloudlets().size());
        for (Cloudlet.Snapshot cs : snap.hostCloudlets()) {
            writeCloudletSnapshot(dos, cs);
        }

        dos.writeLong(snap.eventCount());
        dos.writeLong(snap.eventHashXor());
        dos.writeLong(snap.eventHashSum());
        dos.writeLong(snap.totalEventsProcessed());
        dos.writeLong(snap.lazyCancelledEvents());

        dos.writeInt(snap.debugExecutedEvents().size());
        for (Event e : snap.debugExecutedEvents()) {
            writeEvent(dos, e);
        }
        dos.flush();
    }

    public static PartitionSnapshot readWorkerSnapshot(InputStream in) throws IOException {
        DataInputStream dis = new DataInputStream(new BufferedInputStream(in));
        int magic = dis.readInt();
        if (magic != MAGIC_WORKER) {
            throw new IOException("Invalid worker checkpoint magic: " + Integer.toHexString(magic));
        }
        long windowId = dis.readLong();
        int partitionId = dis.readInt();
        long clockTickUs = dis.readLong();

        List<RemoteEvent> localQueue = readRemoteEvents(dis);

        int shadowCount = dis.readInt();
        Map<Long, ResourceCapacity> shadows = new TreeMap<>();
        for (int i = 0; i < shadowCount; i++) {
            long id = dis.readLong();
            shadows.put(id, readCapacity(dis));
        }

        int vmCount = dis.readInt();
        List<Vm.Snapshot> brokerVms = new ArrayList<>(vmCount);
        for (int i = 0; i < vmCount; i++) {
            brokerVms.add(readVmSnapshot(dis));
        }

        int brokerCloudletCount = dis.readInt();
        List<Cloudlet.Snapshot> brokerCloudlets = new ArrayList<>(brokerCloudletCount);
        for (int i = 0; i < brokerCloudletCount; i++) {
            brokerCloudlets.add(readCloudletSnapshot(dis));
        }

        List<Long> dispatchedIds = readLongList(dis);
        List<Long> waitingIds = readLongList(dis);
        long brokerSeq = dis.readLong();
        int placedVms = dis.readInt();
        int rejectedVms = dis.readInt();
        int completedCloudlets = dis.readInt();
        int rrIndex = dis.readInt();

        int hostCount = dis.readInt();
        List<Host.Snapshot> localHosts = new ArrayList<>(hostCount);
        for (int i = 0; i < hostCount; i++) {
            localHosts.add(readHostSnapshot(dis));
        }

        int hostCloudletCount = dis.readInt();
        List<Cloudlet.Snapshot> hostCloudlets = new ArrayList<>(hostCloudletCount);
        for (int i = 0; i < hostCloudletCount; i++) {
            hostCloudlets.add(readCloudletSnapshot(dis));
        }

        long eventCount = dis.readLong();
        long eventHashXor = dis.readLong();
        long eventHashSum = dis.readLong();
        long totalProcessed = dis.readLong();
        long lazyCancelled = dis.readLong();

        int debugCount = dis.readInt();
        List<Event> debugEvents = new ArrayList<>(debugCount);
        for (int i = 0; i < debugCount; i++) {
            debugEvents.add(readEvent(dis));
        }

        return new PartitionSnapshot(
                windowId,
                partitionId,
                clockTickUs,
                localQueue,
                shadows,
                brokerVms,
                brokerCloudlets,
                dispatchedIds,
                waitingIds,
                brokerSeq,
                placedVms,
                rejectedVms,
                completedCloudlets,
                rrIndex,
                localHosts,
                hostCloudlets,
                eventCount,
                eventHashXor,
                eventHashSum,
                totalProcessed,
                lazyCancelled,
                debugEvents
        );
    }

    public static void writeCoordinatorCheckpoint(OutputStream out, CoordinatorCheckpoint ckpt)
            throws IOException {
        DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(out));
        dos.writeInt(MAGIC_COORDINATOR);
        dos.writeUTF(ckpt.runId());
        dos.writeLong(ckpt.windowId());
        dos.writeLong(ckpt.attemptId());
        dos.writeLong(ckpt.nextTStartUs());
        dos.writeInt(ckpt.nextLocalTimes().length);
        for (long t : ckpt.nextLocalTimes()) {
            dos.writeLong(t);
        }
        dos.writeInt(ckpt.inboundBuffers().size());
        for (List<RemoteEvent> list : ckpt.inboundBuffers()) {
            writeRemoteEvents(dos, list);
        }
        dos.flush();
    }

    public static CoordinatorCheckpoint readCoordinatorCheckpoint(InputStream in) throws IOException {
        DataInputStream dis = new DataInputStream(new BufferedInputStream(in));
        int magic = dis.readInt();
        if (magic != MAGIC_COORDINATOR) {
            throw new IOException("Invalid coordinator checkpoint magic: " + Integer.toHexString(magic));
        }
        String runId = dis.readUTF();
        long windowId = dis.readLong();
        long attemptId = dis.readLong();
        long nextTStartUs = dis.readLong();
        int n = dis.readInt();
        long[] nextTimes = new long[n];
        for (int i = 0; i < n; i++) {
            nextTimes[i] = dis.readLong();
        }
        int bufCount = dis.readInt();
        List<List<RemoteEvent>> buffers = new ArrayList<>(bufCount);
        for (int i = 0; i < bufCount; i++) {
            buffers.add(readRemoteEvents(dis));
        }
        return new CoordinatorCheckpoint(runId, windowId, attemptId, nextTStartUs, nextTimes, buffers);
    }

    private static void writeRemoteEvents(DataOutputStream dos, List<RemoteEvent> events)
            throws IOException {
        dos.writeInt(events.size());
        for (RemoteEvent re : events) {
            writeEvent(dos, re.event());
            if (re.vmRequested() != null) {
                dos.writeByte(1);
                writeCapacity(dos, re.vmRequested());
            } else if (re.cloudletDispatch() != null) {
                dos.writeByte(2);
                CloudletDispatch d = re.cloudletDispatch();
                dos.writeLong(d.lengthMi());
                dos.writeInt(d.requiredPes());
                dos.writeLong(d.submittedAtUs());
                dos.writeLong(d.queuedAtUs());
            } else {
                dos.writeByte(0);
            }
        }
    }

    private static List<RemoteEvent> readRemoteEvents(DataInputStream dis) throws IOException {
        int count = dis.readInt();
        List<RemoteEvent> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Event e = readEvent(dis);
            byte kind = dis.readByte();
            RemoteEvent re = switch (kind) {
                case 1 -> RemoteEvent.withVm(e, readCapacity(dis));
                case 2 -> RemoteEvent.withCloudlet(e, new CloudletDispatch(
                        dis.readLong(), dis.readInt(), dis.readLong(), dis.readLong()));
                default -> RemoteEvent.plain(e);
            };
            list.add(re);
        }
        return list;
    }

    private static void writeEvent(DataOutputStream dos, Event e) throws IOException {
        dos.writeLong(e.timestampUs());
        dos.writeLong(e.sourceEntityId());
        dos.writeLong(e.perEntitySeq());
        dos.writeInt(e.type().ordinal());
        dos.writeLong(e.targetEntityId());
        dos.writeLong(e.payloadId());
        dos.writeLong(e.payloadValue());
    }

    private static Event readEvent(DataInputStream dis) throws IOException {
        long ts = dis.readLong();
        long src = dis.readLong();
        long seq = dis.readLong();
        EventType type = EventType.values()[dis.readInt()];
        long tgt = dis.readLong();
        long pid = dis.readLong();
        long pval = dis.readLong();
        return new Event(ts, src, seq, type, tgt, pid, pval);
    }

    private static void writeCapacity(DataOutputStream dos, ResourceCapacity c) throws IOException {
        dos.writeLong(c.mips());
        dos.writeInt(c.cores());
        dos.writeLong(c.ramMb());
        dos.writeLong(c.bwMbps());
        dos.writeLong(c.storageMb());
    }

    private static ResourceCapacity readCapacity(DataInputStream dis) throws IOException {
        return new ResourceCapacity(
                dis.readLong(),
                dis.readInt(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong()
        );
    }

    private static void writeVmSnapshot(DataOutputStream dos, Vm.Snapshot s) throws IOException {
        dos.writeLong(s.id());
        writeCapacity(dos, s.requested());
        dos.writeLong(s.hostId());
        dos.writeInt(s.state().ordinal());
        dos.writeLong(s.createdAtUs());
        dos.writeLong(s.placedAtUs());
        dos.writeLong(s.startedAtUs());
        dos.writeLong(s.destroyedAtUs());
        dos.writeLong(s.perEntitySeq());
    }

    private static Vm.Snapshot readVmSnapshot(DataInputStream dis) throws IOException {
        return new Vm.Snapshot(
                dis.readLong(),
                readCapacity(dis),
                dis.readLong(),
                VmState.values()[dis.readInt()],
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong()
        );
    }

    private static void writeCloudletSnapshot(DataOutputStream dos, Cloudlet.Snapshot s)
            throws IOException {
        dos.writeLong(s.id());
        dos.writeLong(s.lengthMi());
        dos.writeInt(s.requiredPes());
        dos.writeLong(s.vmId());
        dos.writeLong(s.hostId());
        dos.writeInt(s.state().ordinal());
        dos.writeLong(s.submittedAtUs());
        dos.writeLong(s.queuedAtUs());
        dos.writeLong(s.startedAtUs());
        dos.writeLong(s.finishedAtUs());
        dos.writeLong(s.remainingMicroMi());
        dos.writeLong(s.lastProgressUs());
        dos.writeLong(s.allocatedMips());
        dos.writeLong(s.scheduleVersion());
        dos.writeLong(s.perEntitySeq());
    }

    private static Cloudlet.Snapshot readCloudletSnapshot(DataInputStream dis) throws IOException {
        return new Cloudlet.Snapshot(
                dis.readLong(),
                dis.readLong(),
                dis.readInt(),
                dis.readLong(),
                dis.readLong(),
                CloudletState.values()[dis.readInt()],
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong(),
                dis.readLong()
        );
    }

    private static void writeHostSnapshot(DataOutputStream dos, Host.Snapshot s) throws IOException {
        dos.writeLong(s.id());
        writeCapacity(dos, s.totalCapacity());
        writeCapacity(dos, s.availableCapacity());
        dos.writeLong(s.totalExecutedMicroMi());
        dos.writeLong(s.perEntitySeq());
        dos.writeInt(s.admittedVms().size());
        for (Vm.Snapshot vs : s.admittedVms()) {
            writeVmSnapshot(dos, vs);
        }
        dos.writeInt(s.vmActiveCloudletIds().size());
        for (Map.Entry<Long, List<Long>> e : s.vmActiveCloudletIds().entrySet()) {
            dos.writeLong(e.getKey());
            writeLongList(dos, e.getValue());
        }
    }

    private static Host.Snapshot readHostSnapshot(DataInputStream dis) throws IOException {
        long id = dis.readLong();
        ResourceCapacity total = readCapacity(dis);
        ResourceCapacity avail = readCapacity(dis);
        long executed = dis.readLong();
        long seq = dis.readLong();
        int vmCount = dis.readInt();
        List<Vm.Snapshot> vms = new ArrayList<>(vmCount);
        for (int i = 0; i < vmCount; i++) {
            vms.add(readVmSnapshot(dis));
        }
        int mapCount = dis.readInt();
        Map<Long, List<Long>> activeIds = new LinkedHashMap<>();
        for (int i = 0; i < mapCount; i++) {
            long vmId = dis.readLong();
            activeIds.put(vmId, readLongList(dis));
        }
        return new Host.Snapshot(id, total, avail, executed, seq, vms, activeIds);
    }

    private static void writeLongList(DataOutputStream dos, List<Long> list) throws IOException {
        dos.writeInt(list.size());
        for (Long v : list) {
            dos.writeLong(v);
        }
    }

    private static List<Long> readLongList(DataInputStream dis) throws IOException {
        int count = dis.readInt();
        List<Long> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(dis.readLong());
        }
        return list;
    }
}
