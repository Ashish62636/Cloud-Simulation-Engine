package com.cloudsim.core.partition;

import com.cloudsim.core.Event;
import com.cloudsim.core.model.ResourceCapacity;

import java.util.Objects;

/**
 * Event paired with optional cross-partition metadata needed when the target partition
 * does not share in-memory Java entity references with the Broker.
 */
public record RemoteEvent(
        Event event,
        ResourceCapacity vmRequested,
        CloudletDispatch cloudletDispatch
) implements Comparable<RemoteEvent> {

    public RemoteEvent {
        Objects.requireNonNull(event, "event must not be null");
    }

    public static RemoteEvent plain(Event event) {
        return new RemoteEvent(event, null, null);
    }

    public static RemoteEvent withVm(Event event, ResourceCapacity requested) {
        return new RemoteEvent(event, Objects.requireNonNull(requested), null);
    }

    public static RemoteEvent withCloudlet(Event event, CloudletDispatch dispatch) {
        return new RemoteEvent(event, null, Objects.requireNonNull(dispatch));
    }

    @Override
    public int compareTo(RemoteEvent other) {
        return this.event.compareTo(other.event);
    }

    /**
     * Cloudlet creation and queue timing metadata carried on {@code CLOUDLET_EXEC_REQUEST}.
     */
    public record CloudletDispatch(
            long lengthMi,
            int requiredPes,
            long submittedAtUs,
            long queuedAtUs
    ) {
    }
}
