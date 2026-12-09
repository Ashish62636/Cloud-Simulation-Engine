package com.cloudsim.core;

import com.cloudsim.core.model.ResourceCapacity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.PriorityQueue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoreUnitsAndOrderingTest {

    @Test
    void priorityQueueOrdersByTimestampSourceEntityAndSequence() {
        PriorityQueue<Event> pq = new PriorityQueue<>();
        Event e4 = new Event(200L, 1L, 0L, EventType.CLOUDLET_COMPLETE, 0L, 1L, 0L);
        Event e2 = new Event(100L, 1L, 2L, EventType.HOST_PLACEMENT_ACK, 0L, 1L, 1L);
        Event e3 = new Event(100L, 2L, 0L, EventType.HOST_PLACEMENT_ACK, 0L, 2L, 2L);
        Event e1 = new Event(100L, 1L, 1L, EventType.HOST_PLACEMENT_ACK, 0L, 1L, 1L);

        pq.add(e4);
        pq.add(e2);
        pq.add(e3);
        pq.add(e1);

        assertThat(pq.poll()).isEqualTo(e1);
        assertThat(pq.poll()).isEqualTo(e2);
        assertThat(pq.poll()).isEqualTo(e3);
        assertThat(pq.poll()).isEqualTo(e4);
    }

    @Test
    void simClockEnforcesMonotonicity() {
        SimClock clock = new SimClock();
        assertThat(clock.now()).isZero();
        clock.advanceTo(1_000L);
        clock.advanceTo(1_000L);
        assertThat(clock.now()).isEqualTo(1_000L);

        assertThatThrownBy(() -> clock.advanceTo(999L))
                .isInstanceOf(IllegalStateException.class);
    }

    @ParameterizedTest
    @CsvSource({
            "0, 1000, 0",
            "1000, 1000, 1000000",
            "1, 3, 333334",
            "10000000000000, 1000000, 10000000000000"
    })
    void computeExecutionTicksRoundsUpAndHandlesLargeValues(
            long remainingMi, long mips, long expectedTicks) {
        assertThat(SimUnits.computeExecutionTicks(remainingMi, mips)).isEqualTo(expectedTicks);
    }

    @Test
    void partitionRouterHandlesSingleAndMultiWorkerLayouts() {
        assertThat(PartitionRouter.partitionForBroker()).isZero();
        assertThat(PartitionRouter.partitionForHost(1L, 1)).isZero();
        assertThat(PartitionRouter.partitionForHost(4L, 1)).isZero();

        // N = 4 -> partition 0 = Broker, host partitions = 1, 2, 3
        assertThat(PartitionRouter.partitionForHost(1L, 4)).isEqualTo(1);
        assertThat(PartitionRouter.partitionForHost(2L, 4)).isEqualTo(2);
        assertThat(PartitionRouter.partitionForHost(3L, 4)).isEqualTo(3);
        assertThat(PartitionRouter.partitionForHost(4L, 4)).isEqualTo(1);
    }

    @Test
    void resourceCapacityRejectsNegativeAndOvercommit() {
        assertThatThrownBy(() -> new ResourceCapacity(-1L, 1, 1024L, 100L, 1000L))
                .isInstanceOf(IllegalArgumentException.class);

        ResourceCapacity hostCap = new ResourceCapacity(2000L, 2, 2048L, 1000L, 10_000L);
        ResourceCapacity tooBig = new ResourceCapacity(3000L, 1, 512L, 100L, 1000L);
        assertThat(hostCap.fits(tooBig)).isFalse();
        assertThatThrownBy(() -> hostCap.subtract(tooBig))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void runConfigRequiresPositiveWorkersAndLatency() {
        assertThatThrownBy(() -> RunConfig.of(42L, 0, 1000L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RunConfig.of(42L, 1, 0L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
