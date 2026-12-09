package com.cloudsim.core;

import java.util.Objects;

/**
 * Immutable simulation event ordered strictly by logical identity
 * {@code (timestampUs, sourceEntityId, perEntitySeq)} so ordering never depends on worker count N.
 */
public record Event(
        long timestampUs,
        long sourceEntityId,
        long perEntitySeq,
        EventType type,
        long targetEntityId,
        long payloadId,
        long payloadValue
) implements Comparable<Event> {

    public Event {
        if (timestampUs < 0L) {
            throw new IllegalArgumentException("timestampUs must be >= 0, got " + timestampUs);
        }
        if (sourceEntityId < 0L) {
            throw new IllegalArgumentException("sourceEntityId must be >= 0, got " + sourceEntityId);
        }
        if (perEntitySeq < 0L) {
            throw new IllegalArgumentException("perEntitySeq must be >= 0, got " + perEntitySeq);
        }
        Objects.requireNonNull(type, "type must not be null");
        if (targetEntityId < 0L) {
            throw new IllegalArgumentException("targetEntityId must be >= 0, got " + targetEntityId);
        }
    }

    @Override
    public int compareTo(Event other) {
        int cmp = Long.compare(this.timestampUs, other.timestampUs);
        if (cmp != 0) {
            return cmp;
        }
        cmp = Long.compare(this.sourceEntityId, other.sourceEntityId);
        if (cmp != 0) {
            return cmp;
        }
        return Long.compare(this.perEntitySeq, other.perEntitySeq);
    }
}
