package com.cloudsim.core.model;

import com.cloudsim.core.Hasher64;
import com.cloudsim.core.SimUnits;

/**
 * Cloudlet (workload task) executed on a {@link Vm}.
 */
public final class Cloudlet {

    private final long id;
    private final long lengthMi;
    private final int requiredPes;
    private long vmId = -1L;
    private long hostId = -1L;
    private CloudletState state = CloudletState.SUBMITTED;
    private long submittedAtUs;
    private long queuedAtUs = -1L;
    private long startedAtUs = -1L;
    private long finishedAtUs = -1L;
    private long remainingMicroMi;
    private long lastProgressUs = -1L;
    private long allocatedMips;
    private long scheduleVersion;
    private long perEntitySeq;

    public Cloudlet(long id, long lengthMi, int requiredPes, long submittedAtUs) {
        if (id < 1L) {
            throw new IllegalArgumentException("Cloudlet id must be >= 1, got " + id);
        }
        if (lengthMi <= 0L) {
            throw new IllegalArgumentException("lengthMi must be > 0, got " + lengthMi);
        }
        if (requiredPes <= 0) {
            throw new IllegalArgumentException("requiredPes must be > 0, got " + requiredPes);
        }
        this.id = id;
        this.lengthMi = lengthMi;
        this.requiredPes = requiredPes;
        this.submittedAtUs = submittedAtUs;
        this.remainingMicroMi = SimUnits.toMicroMi(lengthMi);
    }

    public long id() {
        return id;
    }

    public long lengthMi() {
        return lengthMi;
    }

    public int requiredPes() {
        return requiredPes;
    }

    public long vmId() {
        return vmId;
    }

    public long hostId() {
        return hostId;
    }

    public CloudletState state() {
        return state;
    }

    public long submittedAtUs() {
        return submittedAtUs;
    }

    public long queuedAtUs() {
        return queuedAtUs;
    }

    public long startedAtUs() {
        return startedAtUs;
    }

    public long finishedAtUs() {
        return finishedAtUs;
    }

    public long remainingMicroMi() {
        return remainingMicroMi;
    }

    public long scheduleVersion() {
        return scheduleVersion;
    }

    public long perEntitySeq() {
        return perEntitySeq;
    }

    public long nextSeq() {
        return perEntitySeq++;
    }

    public void markQueued(long assignedVmId, long assignedHostId, long timestampUs) {
        this.vmId = assignedVmId;
        this.hostId = assignedHostId;
        this.queuedAtUs = timestampUs;
        this.state = CloudletState.QUEUED;
    }

    public void startExecution(long timestampUs, long initialMips) {
        if (this.startedAtUs < 0L) {
            this.startedAtUs = timestampUs;
        }
        this.lastProgressUs = timestampUs;
        this.allocatedMips = initialMips;
        this.state = CloudletState.EXECUTING;
    }

    /**
     * Advances remaining work up to {@code nowUs} using the previously assigned MIPS share.
     *
     * @return micro-MI executed during this interval
     */
    public long advanceWork(long nowUs) {
        if (state != CloudletState.EXECUTING || lastProgressUs < 0L || nowUs <= lastProgressUs) {
            this.lastProgressUs = nowUs;
            return 0L;
        }
        long elapsedTicks = nowUs - lastProgressUs;
        long executed = Math.min(remainingMicroMi, elapsedTicks * allocatedMips);
        remainingMicroMi -= executed;
        lastProgressUs = nowUs;
        return executed;
    }

    public void updateAllocatedMips(long newMips) {
        this.allocatedMips = newMips;
    }

    public long bumpScheduleVersion() {
        return ++scheduleVersion;
    }

    public void markDone(long timestampUs) {
        this.remainingMicroMi = 0L;
        this.finishedAtUs = timestampUs;
        this.state = CloudletState.DONE;
    }

    public long waitTimeUs() {
        if (startedAtUs < 0L) {
            return 0L;
        }
        return startedAtUs - submittedAtUs;
    }

    public long stateHash() {
        long h = Hasher64.mix64(id);
        h = Hasher64.combine(h, state.ordinal());
        h = Hasher64.combine(h, vmId);
        h = Hasher64.combine(h, hostId);
        h = Hasher64.combine(h, lengthMi);
        h = Hasher64.combine(h, requiredPes);
        h = Hasher64.combine(h, submittedAtUs);
        h = Hasher64.combine(h, startedAtUs);
        h = Hasher64.combine(h, finishedAtUs);
        h = Hasher64.combine(h, remainingMicroMi);
        h = Hasher64.combine(h, scheduleVersion);
        h = Hasher64.combine(h, perEntitySeq);
        return h;
    }

    public Snapshot toSnapshot() {
        return new Snapshot(
                id,
                lengthMi,
                requiredPes,
                vmId,
                hostId,
                state,
                submittedAtUs,
                queuedAtUs,
                startedAtUs,
                finishedAtUs,
                remainingMicroMi,
                lastProgressUs,
                allocatedMips,
                scheduleVersion,
                perEntitySeq
        );
    }

    public static Cloudlet fromSnapshot(Snapshot s) {
        Cloudlet c = new Cloudlet(s.id(), s.lengthMi(), s.requiredPes(), s.submittedAtUs());
        c.vmId = s.vmId();
        c.hostId = s.hostId();
        c.state = s.state();
        c.queuedAtUs = s.queuedAtUs();
        c.startedAtUs = s.startedAtUs();
        c.finishedAtUs = s.finishedAtUs();
        c.remainingMicroMi = s.remainingMicroMi();
        c.lastProgressUs = s.lastProgressUs();
        c.allocatedMips = s.allocatedMips();
        c.scheduleVersion = s.scheduleVersion();
        c.perEntitySeq = s.perEntitySeq();
        return c;
    }

    public record Snapshot(
            long id,
            long lengthMi,
            int requiredPes,
            long vmId,
            long hostId,
            CloudletState state,
            long submittedAtUs,
            long queuedAtUs,
            long startedAtUs,
            long finishedAtUs,
            long remainingMicroMi,
            long lastProgressUs,
            long allocatedMips,
            long scheduleVersion,
            long perEntitySeq
    ) {
    }
}
