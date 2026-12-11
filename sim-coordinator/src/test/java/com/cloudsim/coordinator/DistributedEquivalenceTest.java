package com.cloudsim.coordinator;

import com.cloudsim.core.RunConfig;
import com.cloudsim.core.engine.SimulationEngine;
import com.cloudsim.core.engine.SimulationStats;
import com.cloudsim.core.model.ResourceCapacity;
import com.cloudsim.core.partition.ScenarioSpec;
import com.cloudsim.core.partition.ScenarioSpec.CloudletInit;
import com.cloudsim.core.partition.ScenarioSpec.HostInit;
import com.cloudsim.core.partition.ScenarioSpec.VmInit;
import com.cloudsim.core.scheduler.BestFitVmAllocationPolicy;
import com.cloudsim.core.scheduler.CloudletSchedulerType;
import com.cloudsim.core.scheduler.RoundRobinCloudletScheduler;
import com.cloudsim.core.scheduler.VmAllocationPolicyType;
import com.cloudsim.core.workload.WorkloadGenerator;
import com.cloudsim.core.workload.WorkloadGenerator.WorkloadSpec;
import com.cloudsim.worker.WorkerGrpcClient;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class DistributedEquivalenceTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4, 8})
    void distributedGrpcRunMatchesSingleNodeForSeed(int workerCount) throws Exception {
        long seed = 202612L;
        WorkloadSpec spec = new WorkloadSpec(
                6,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                12,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                120,
                0L,
                25_000L,
                500L,
                3500L,
                1
        );

        SimulationEngine singleNode = new SimulationEngine(
                new RunConfig(seed, 1, 10_000L, true),
                new BestFitVmAllocationPolicy(),
                new RoundRobinCloudletScheduler());
        WorkloadGenerator.populate(singleNode, spec);
        SimulationStats expected = singleNode.run();

        ScenarioSpec scenario = ScenarioSpec.fromWorkload(seed, spec);
        RunConfig distConfig = new RunConfig(seed, workerCount, 10_000L, true);

        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(0)) {
            server.start();
            List<WorkerGrpcClient> workers = startWorkers(server.port(), workerCount);
            try {
                SimulationStats actual = server.submitRun(RunRequest.of(
                        "equiv-n" + workerCount,
                        distConfig,
                        scenario,
                        VmAllocationPolicyType.BEST_FIT,
                        CloudletSchedulerType.ROUND_ROBIN
                )).get(30, TimeUnit.SECONDS);

                assertThat(actual).isEqualTo(expected);
            } finally {
                closeWorkers(workers);
            }
        }
    }

    @Test
    void goldenScenarioMatchesOverGrpcWithTwoAndFourWorkers() throws Exception {
        ScenarioSpec scenario = new ScenarioSpec(
                List.of(new HostInit(1L, "host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L))),
                List.of(new VmInit(2L, "vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L)),
                List.of(
                        new CloudletInit(3L, "c-1", 10_000L, 1, 0L),
                        new CloudletInit(4L, "c-2", 6_000L, 1, 4_000_000L)
                )
        );

        SimulationEngine baseline = new SimulationEngine(new RunConfig(1L, 1, 10_000L, true));
        baseline.addHost("host-0", new ResourceCapacity(2000L, 2, 4096L, 1000L, 10_000L));
        baseline.submitVm("vm-0", new ResourceCapacity(1000L, 1, 1024L, 500L, 2000L), 0L);
        baseline.submitCloudlet("c-1", 10_000L, 1, 0L);
        baseline.submitCloudlet("c-2", 6_000L, 1, 4_000_000L);
        SimulationStats expected = baseline.run();

        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(0)) {
            server.start();
            List<WorkerGrpcClient> workers = startWorkers(server.port(), 4);
            try {
                SimulationStats actual = server.submitRun(RunRequest.of(
                        "golden-n4",
                        new RunConfig(1L, 4, 10_000L, true),
                        scenario,
                        VmAllocationPolicyType.FIRST_FIT,
                        CloudletSchedulerType.FIRST_FIT
                )).get(30, TimeUnit.SECONDS);

                assertThat(actual).isEqualTo(expected);
            } finally {
                closeWorkers(workers);
            }
        }
    }

    @Test
    void pooledWorkersServeMultipleSequentialRunsOfDifferentSizes() throws Exception {
        WorkloadSpec spec = new WorkloadSpec(
                4,
                new ResourceCapacity(4000L, 4, 8192L, 2000L, 40_000L),
                8,
                new ResourceCapacity(1000L, 1, 1024L, 250L, 2000L),
                60,
                0L,
                15_000L,
                300L,
                2000L,
                1
        );

        try (CoordinatorGrpcServer server = new CoordinatorGrpcServer(0)) {
            server.start();
            List<WorkerGrpcClient> workers = startWorkers(server.port(), 4);
            try {
                ScenarioSpec s1 = ScenarioSpec.fromWorkload(101L, spec);
                SimulationStats r1 = server.submitRun(RunRequest.of(
                        "pool-run-1",
                        new RunConfig(101L, 4, 10_000L, true),
                        s1,
                        VmAllocationPolicyType.FIRST_FIT,
                        CloudletSchedulerType.FIRST_FIT
                )).get(30, TimeUnit.SECONDS);

                ScenarioSpec s2 = ScenarioSpec.fromWorkload(202L, spec);
                SimulationStats r2 = server.submitRun(RunRequest.of(
                        "pool-run-2",
                        new RunConfig(202L, 2, 10_000L, true),
                        s2,
                        VmAllocationPolicyType.BEST_FIT,
                        CloudletSchedulerType.ROUND_ROBIN
                )).get(30, TimeUnit.SECONDS);

                assertThat(r1.completedCloudlets()).isEqualTo(60);
                assertThat(r2.completedCloudlets()).isEqualTo(60);
            } finally {
                closeWorkers(workers);
            }
        }
    }

    private static List<WorkerGrpcClient> startWorkers(int port, int count) {
        List<WorkerGrpcClient> workers = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", port)
                    .usePlaintext()
                    .build();
            WorkerGrpcClient client = new WorkerGrpcClient("test-worker-" + i, channel, true);
            client.start();
            workers.add(client);
        }
        return workers;
    }

    private static void closeWorkers(List<WorkerGrpcClient> workers) {
        for (WorkerGrpcClient w : workers) {
            w.close();
        }
    }
}
