package com.cloudsim.core.model;

import com.cloudsim.core.Hasher64;

import java.util.Objects;

/**
 * Virtual Machine entity placed on a {@link Host}.
 */
public final class Vm {

    private final long id;
    private final ResourceCapacity requested;
    private long hostId = -1L;
    private VmState state = VmState.CREATED;
    private long createdAtUs;
    private long placedAtUs = -1L;
    private long startedAtUs = -1L;
    private long destroyedAtUs = -1L;
    private long perEntitySeq;

    public Vm(long id, ResourceCapacity requested, long createdAtUs) {
        if (id < 1L) {
            throw new IllegalArgumentException("Vm id must be >= 1, got " + id);
        }
        this.id = id;
        this.requested = Objects.requireNonNull(requested, "requested must not be null");
        if (requested.mips() <= 0L || requested.cores() <= 0) {
            throw new IllegalArgumentException("Vm must request > 0 mips and cores");
        }
        this.createdAtUs = createdAtUs;
    }

    public long id() {
        return id;
    }

    public ResourceCapacity requested() {
        return requested;
    }

    public long hostId() {
        return hostId;
    }

    public VmState state() {
        return state;
    }

    public long createdAtUs() {
        return createdAtUs;
    }

    public long placedAtUs() {
        return placedAtUs;
    }

    public long startedAtUs() {
        return startedAtUs;
    }

    public long destroyedAtUs() {
        return destroyedAtUs;
    }

    public long perEntitySeq() {
        return perEntitySeq;
    }

    public long nextSeq() {
        return perEntitySeq++;
    }

    public void markPlaced(long targetHostId, long timestampUs) {
        this.hostId = targetHostId;
        this.placedAtUs = timestampUs;
        this.state = VmState.PLACED;
    }

    public void markRunning(long timestampUs) {
        this.startedAtUs = timestampUs;
        this.state = VmState.RUNNING;
    }

    public void markRejected(long timestampUs) {
        this.destroyedAtUs = timestampUs;
        this.state = VmState.REJECTED;
    }

    public void markDestroyed(long timestampUs) {
        this.destroyedAtUs = timestampUs;
        this.state = VmState.DESTROYED;
    }

    public long stateHash() {
        long h = Hasher64.mix64(id);
        h = Hasher64.combine(h, state.ordinal());
        h = Hasher64.combine(h, hostId);
        h = Hasher64.combine(h, requested.mips());
        h = Hasher64.combine(h, requested.cores());
        h = Hasher64.combine(h, requested.ramMb());
        h = Hasher64.combine(h, placedAtUs);
        h = Hasher64.combine(h, startedAtUs);
        h = Hasher64.combine(h, destroyedAtUs);
        h = Hasher64.combine(h, perEntitySeq);
        return h;
    }

    public Snapshot toSnapshot() {
        return new Snapshot(
                id,
                requested,
                hostId,
                state,
                createdAtUs,
                placedAtUs,
                startedAtUs,
                destroyedAtUs,
                perEntitySeq
        );
    }

    public static Vm fromSnapshot(Snapshot s) {
        Vm vm = new Vm(s.id(), s.requested(), s.createdAtUs());
        vm.hostId = s.hostId();
        vm.state = s.state();
        vm.placedAtUs = s.placedAtUs();
        vm.startedAtUs = s.startedAtUs();
        vm.destroyedAtUs = s.destroyedAtUs();
        vm.perEntitySeq = s.perEntitySeq();
        return vm;
    }

    public record Snapshot(
            long id,
            ResourceCapacity requested,
            long hostId,
            VmState state,
            long createdAtUs,
            long placedAtUs,
            long startedAtUs,
            long destroyedAtUs,
            long perEntitySeq
    ) {
    }
}
