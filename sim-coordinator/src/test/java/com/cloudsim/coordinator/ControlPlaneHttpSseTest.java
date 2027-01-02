package com.cloudsim.coordinator;

import com.cloudsim.checkpoint.FileCheckpointStore;
import com.cloudsim.worker.WorkerGrpcClient;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ControlPlaneHttpSseTest {

    @TempDir
    Path tempDir;

    @Test
    void clusterListAndSseProgressStreamReportRunLifecycle() throws Exception {
        try (CoordinatorGrpcServer grpc = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), new FileCheckpointStore(tempDir), 8, 10_000L);
             CoordinatorHttpServer http = new CoordinatorHttpServer(0, grpc.service())) {
            grpc.start();
            http.start();

            FileCheckpointStore store = new FileCheckpointStore(tempDir);
            List<WorkerGrpcClient> workers = new ArrayList<>();
            try {
                for (int i = 0; i < 4; i++) {
                    ManagedChannel ch = ManagedChannelBuilder.forAddress("127.0.0.1", grpc.port())
                            .usePlaintext()
                            .build();
                    WorkerGrpcClient w = new WorkerGrpcClient("pod-ui-" + i, ch, true, store, 500L, null);
                    w.start();
                    workers.add(w);
                }

                HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
                String baseUrl = "http://127.0.0.1:" + http.port();

                long deadline = System.currentTimeMillis() + 5_000L;
                String clusterJson = "";
                while (System.currentTimeMillis() < deadline) {
                    clusterJson = client.send(
                            HttpRequest.newBuilder(URI.create(baseUrl + "/api/cluster")).GET().build(),
                            HttpResponse.BodyHandlers.ofString()).body();
                    if (clusterJson.contains("\"workersConnected\":4")) {
                        break;
                    }
                    Thread.sleep(25);
                }
                assertThat(clusterJson).contains("\"workersConnected\":4");
                assertThat(clusterJson).contains("\"podId\":\"pod-ui-0\"");

                HttpResponse<String> rejectResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/runs"))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString("{\"runId\":\"too-many\",\"workers\":99}"))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(rejectResp.statusCode()).isEqualTo(400);

                HttpResponse<String> submitResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/runs"))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(
                                        "{\"runId\":\"ui-sse-run\",\"workers\":4,\"seed\":123,\"hostCount\":4,"
                                                + "\"vmCount\":8,\"cloudletCount\":120,\"latencyUs\":5000,"
                                                + "\"checkpointIntervalWindows\":2}"))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(submitResp.statusCode()).isEqualTo(202);

                HttpResponse<String> sseResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/runs/ui-sse-run/events"))
                                .header("Accept", "text/event-stream")
                                .GET()
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(sseResp.statusCode()).isEqualTo(200);
                assertThat(sseResp.body()).contains("event: complete");
                assertThat(sseResp.body()).contains("\"status\":\"COMPLETED\"");
                assertThat(sseResp.body()).contains("\"signature\":\"");

                HttpResponse<String> listResp = client.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + "/api/runs")).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(listResp.statusCode()).isEqualTo(200);
                assertThat(listResp.body()).contains("\"runId\":\"ui-sse-run\"");
                assertThat(listResp.body()).contains("\"runId\":\"too-many\"");
                assertThat(listResp.body()).contains("\"status\":\"REJECTED\"");
            } finally {
                for (WorkerGrpcClient w : workers) {
                    w.close();
                }
            }
        }
    }

    @Test
    void cancelPendingRunPreventsExecutionAndMarksFailed() throws Exception {
        try (CoordinatorGrpcServer grpc = new CoordinatorGrpcServer(
                0, new InMemoryRunQueueStore(), new FileCheckpointStore(tempDir), 8, 10_000L);
             CoordinatorHttpServer http = new CoordinatorHttpServer(0, grpc.service())) {
            grpc.start();
            http.start();

            HttpClient client = HttpClient.newHttpClient();
            String baseUrl = "http://127.0.0.1:" + http.port();

            HttpResponse<String> submit = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/runs"))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString("{\"runId\":\"cancel-me\",\"workers\":4}"))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(submit.statusCode()).isEqualTo(202);

            HttpResponse<String> cancel = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/runs/cancel-me/cancel"))
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(cancel.statusCode()).isEqualTo(200);
            assertThat(cancel.body()).contains("\"status\":\"CANCELLED\"");

            HttpResponse<String> get = client.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + "/api/runs/cancel-me")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(get.body()).contains("\"status\":\"FAILED\"");
            assertThat(get.body()).contains("Cancelled by user");
        }
    }
}
