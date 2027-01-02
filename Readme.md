# Cloud Simulation Engine

A deterministic, distributed discrete-event simulator for cloud workloads (**Hosts**, **VMs**, and **Cloudlets**) written in **Java 21**, designed to run identically from single-node baselines (`N = 1`) up to distributed worker clusters (`N = 2, 4, 8`) on Kubernetes with Prometheus/Grafana observability.

> **Current Status:** **Phases 1–4 (Parts 4A, 4B, and 4C)** are implemented across all modules and verified in unit/integration tests and Playwright (`1440×900` & `375×812`). See [docs/architecture.md](docs/architecture.md) for the full technical specification and [docs/benchmarks.md](docs/benchmarks.md) for 1M/10M scaling results.

---

## Repository Structure

```text
.
├── .github/
│   └── workflows/
│       └── ci.yml           # GitHub Actions CI (JDK 21 tests, CLI smoke, Compose smoke, Kind + KEDA chaos smoke)
├── .dockerignore            # Docker build context exclusions
├── pom.xml                  # Maven multi-module parent (Java 21, JUnit 5, AssertJ, jqwik, gRPC, Jedis)
├── deploy/
│   ├── docker/
│   │   ├── Dockerfile.coordinator  # Multi-stage Maven + jlink minimal JRE image (ports 9090, 8080)
│   │   ├── Dockerfile.worker       # Multi-stage Maven + jlink minimal JRE image (port 8081)
│   │   └── docker-compose.yml      # 1 coordinator + 4 worker replicas smoke topology
│   └── k8s/
│       ├── kind-config.yaml        # Kind cluster topology for automated CI verification
│       ├── namespace.yaml          # cloudsim Kubernetes namespace
│       ├── rbac.yaml               # Least-privilege ServiceAccounts + pod-deletion-cost patch Role
│       ├── redis.yaml              # Persistent run queue & active-run lease backend
│       ├── checkpoint-storage.yaml # ReadWriteMany PV/PVC mounted at /checkpoints
│       ├── coordinator.yaml        # Long-lived coordinator Deployment + ClusterIP Service
│       ├── worker.yaml             # KEDA-managed worker Deployment with /drain preStop & probes
│       └── keda-scaledobject.yaml  # KEDA metrics-api ScaledObject tracking sim_workers_demand
│   ├── prometheus/
│   │   ├── prometheus.yml          # Scrape config (coordinator, K8s worker SD, run_id labeldrop)
│   │   └── recording-rules.yml     # 15s p95 latency & event throughput recording rules
│   └── grafana/
│       ├── dashboards/
│       │   └── cloudsim-overview.json  # 10-panel DES throughput, barrier, drift & checkpoint dashboard
│       └── provisioning/           # Datasource & dashboard provisioning YAML configs
├── docs/
│   ├── architecture.md      # System architecture, protocols, and determinism invariants
│   ├── benchmarks.md        # Workload tiers (1M/10M/100M), Amdahl model & CLI/CI benchmark guide
│   └── benchmarks/          # Archived CI benchmark reports & CSV results (small-1m, medium-10m)
├── sim-proto/               # cloudsim.engine.v1 .proto schemas, CheckpointStore/Codec, ProtoCodec
├── sim-core/                # Pure deterministic DES loop, partitioned executor, snapshots, schedulers
├── sim-worker/              # Pooled gRPC worker client, snapshot/restore, HTTP probes & pod-deletion-cost
├── sim-coordinator/         # Coordinator gRPC+HTTP server, RedisRunQueueStore, recovery loop, metrics, SSE
├── sim-bench/               # Seeded workload CLI & scaling benchmark harness
└── sim-ui/                  # Next.js 15 App Router Control Plane, Benchmarks, Metrics & Playwright E2E
```

---

## Design Evolution: Initial Thoughts, Reviews, and Changes Across Stages

Rather than jumping straight into distributed code, the engine design went through iterative reviews to eliminate subtle sources of non-determinism, placement races, and Kubernetes scaling hazards before Phase 1 scaffolding began.

### Stage 0 — Initial Plan & First Architecture Draft
**What we initially thought:**
- Order `Event` records by `(timestamp, sourcePartition, sequenceId)` where `sourcePartition = floorMod(hash(hostId), N)`, and seed per-partition RNGs from `partitionId`.
- Compute a single streaming SHA-256 hash over executed events as the determinism signature.
- Let a separate control-plane service spawn per-run coordinators; partition workloads across workers; apply network latency only to cross-partition messages; overwrite `worker-0.ckpt` at window boundaries; use `String` entity IDs; and let KEDA scale on pending run counts (`sim_pending_runs`).

---

### Stage 1 — First Review: `N`-Independence, Global Decisions & Coordinator Ownership
**What we reviewed & found broken:**
1. **`N`-dependent ordering, RNG, and hashing:** Using `sourcePartition` in `Event` comparisons, RNG seeds, and hash records causes identical workloads to tie-break differently at `N = 1` vs. `N = 4`. A single streaming SHA-256 also fails in distributed runs because no worker sees the global event stream.
2. **No home for global state:** `VmAllocationPolicy`, `CloudletScheduler`, and global Poisson arrivals require cluster-wide visibility, which isolated host partitions do not have.
3. **Lookahead collapse:** Any zero-latency cross-partition interaction drives `lookahead` to `0`, stalling barrier progress.
4. **Control-plane contradiction:** Embedding the control plane inside per-run coordinators conflicts with maintaining a persistent queue for KEDA.
5. **Incomplete checkpoints & missing `tStart` buffers:** Ignoring events already routed by the coordinator (sitting in inbound buffers) and overwriting `worker-0.ckpt` before committing the global marker risks torn recovery.
6. **Practical bottlenecks:** `String` entity IDs allocate heavily at 100M events; unpinned time units invite floating-point drift; gRPC roles and chunking past the default 4 MB frame limit were unspecified; and `run_id` labels on histograms grow Prometheus cardinality unboundedly.

**Why & how we changed it:**
- **Logical `long` identity & partition-independent ordering:** Replaced `String` IDs with `long` IDs via `EntityRegistry`, pinned time to microsecond integer ticks (`SimUnits.TICKS_PER_SECOND = 1_000_000L`), ordered events strictly by `(timestampUs, sourceEntityId, perEntitySeq)`, and seeded `SplittableRandom` from `(runSeed, entityId)` only.
- **Commutative distributed verification:** Replaced single-stream SHA-256 with per-event 64-bit hashes combined commutatively (`eventCount`, `eventHashXor`, `eventHashSum`), keeping sort-merged full-log SHA-256 as an optional debug mode for small runs.
- **Broker / Datacenter Logical Process (`entityId = 0L`):** Centralized global workload generation, shadow capacity tracking, VM placement, and Cloudlet scheduling in a single Broker LP communicating via latency-bearing events.
- **Single long-lived `sim-coordinator`:** Consolidated the Redis-backed run queue, gang-scheduler, and gRPC server into one persistent coordinator service that workers dial into (`<= 10,000` events per chunked `WindowDone`/`WindowStart` frame).
- **Deferred UI scope:** Deferred REST/SSE endpoints and the Web UI to Phase 4 so Phases 1–3 stay focused on CLI/config-driven simulation and resilience.

---

### Stage 2 — Second Review: Unconditional Latency, Placement Races & Safe Autoscaling
**What we reviewed & found remaining:**
1. **Latency scope broke `N = 1` vs. `N >= 2`:** Applying network latency only to *cross-partition* events still gave Broker↔Host zero delay at `N = 1` and non-zero delay at `N = 4`.
2. **Checkpoint overwrite race:** Renaming `worker-0.ckpt` before writing the global marker could leave worker state at window 50 while the marker still pointed to window 40; coordinator buffer snapshot timing relative to routing `WindowDone` batches was also unstated.
3. **KEDA evicting busy workers & pool registration mismatch:** Scaling on *pending* demand drops desired replicas to `0` once a run starts, risking eviction of active workers despite deletion-cost annotations. Pooled workers also do not know a `runId` at startup, and patching pod deletion-cost requires explicit RBAC.
4. **Optimistic placement races:** Because Broker↔Host messages incur latency, concurrent VM placements can overcommit a host before capacity updates return.
5. **Remaining edge cases:**
   - Dedicated Broker partition (`partition 0`) divides by `N - 1 = 0` at `N = 1`.
   - Sharing a VM across Cloudlets makes earlier `CLOUDLET_FINISH` events stale, and `PriorityQueue.remove()` is $O(n)$.
   - Commutative event-set XOR/sum catches missing events, not ordering bugs that alter final entity states.
   - Hash partitioning can skew small host sets; fixed 1 ms latency creates millions of barrier round trips on long runs; and runs requesting `N > maxWorkerReplicas` would wedge the head of the queue forever.

**Why & how we changed it:**
- **Unconditional Broker↔Host latency & tunable lookahead:** Enforced `delay >= networkLatencyTicks` (`>= 1` tick) on **every** Broker↔Host message regardless of `N` or co-location, made `networkLatencyTicks` a `RunConfig` parameter, and added `sim_events_per_window` to measure barrier density.
- **Explicit `N = 1` vs. `N >= 2` partitioning:** `N = 1` places Broker and all Hosts in partition `0`; `N >= 2` isolates the Broker on partition `0` and maps sorted Host IDs round-robin with a `+1` offset (`1 + (hostId - 1) % (N - 1)`), avoiding divide-by-zero and hash skew.
- **Optimistic Broker reservation + Host admission:** Broker reserves shadow capacity (`CREATED -> PLACED`) and Hosts enforce authoritative admission (`PLACED -> RUNNING` or `PLACED -> REJECTED`), giving `sim_vm_rejections_total` real semantics.
- **Lazy event cancellation + final-state digest:** Added a monotonic `scheduleVersion` per Cloudlet so stale `CLOUDLET_FINISH` events are discarded in $O(1)$ at pop time, and added a commutative **final-state digest** (`entityCount`, `stateHashXor`, `stateHashSum`) alongside event hashes.
- **Window-versioned atomic checkpoints & failure recovery:** Scoped all snapshot files by window (`worker-<p>-w<w>.ckpt`, `coord-buffers-w<w>.ckpt` taken post-routing, and `global-marker-w<w>.json` committed last before pruning `< w`), included `scheduleVersion` and Broker shadow capacity in the snapshot scope, and specified heartbeat/window timeouts, `maxRecoveryAttempts`, and coordinator-crash recovery.
- **Total-demand autoscaling & submit validation:** Switched KEDA to `sim_workers_demand = busyWorkers + pendingWorkersNeeded + recoveringWorkersNeeded`, paired with RBAC `patch` on pods (`pod-deletion-cost`), `preStop` drain + stabilization window, idle `RegisterWorker` before `AssignPartition`, and immediate submit-time rejection when `N > maxWorkerReplicas`.

---

### Stage 3 — Phase 1 Implementation & Verification (Completed)
**What was built:**
- Multi-module Maven workspace ([pom.xml](pom.xml)) targeting Java 21.
- Deterministic core engine in `sim-core`: `SimUnits` (overflow-safe `Math.multiplyExact` + `BigInteger` ceiling math), `RunConfig`, `PartitionRouter`, `SimClock`, `Event`, `EntityRegistry`, `Hasher64`, `SimulationSignature`, `Host`, `Vm`, `Cloudlet`, `ResourceCapacity`, `FirstFit`/`BestFit` VM allocation, `FirstFit`/`RoundRobin` Cloudlet scheduling, `SimulationEngine`, and seeded `WorkloadGenerator` (Poisson arrivals using `StrictMath.log`).
- `sim-bench` Phase 1 CLI runner (`Phase1CliRunner`).

**Verified test results (`mvn test`):**
- `CoreUnitsAndOrderingTest` (9 tests): priority-queue tie-breaking, clock monotonicity, overflow-safe execution tick rounding, `N = 1` vs. `N = 4` partitioning, resource bounds.
- `SimulationEngineTest` (4 tests): hand-computed fair-share & lazy-cancellation golden scenario, `BestFit`/`RoundRobin` + VM rejection, 100-run determinism with full-log SHA-256, and 1M+ event two-run determinism.
- `SimulationPropertiesTest` (1 jqwik property test, 30 randomized tries): non-negative host resources and seed determinism across random seeds, host/VM/cloudlet counts, and latencies.

### Stage 4 — CI, Branch Protection & Safe Testing Environments
**What we set up:**
- **GitHub Actions CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)):** Configured on `ubuntu-latest` using `actions/checkout@v6` and `actions/setup-java@v5` (Node.js 24 native, Temurin JDK 21, Maven cache) to run `mvn -B test` and the 250k-cloudlet (1M+ event) `Phase1CliRunner` smoke check on every PR and push to `main`.
- **Protected `main` branch (Option A ruleset):** Enabled `Restrict deletions`, `Block force pushes`, `Require a pull request before merging` (`Required approvals = 0` for solo development), and `Require status checks to pass` (`build-and-test`).
- **Execution & safety split across phases:**
  - **Phase 1 (Local JVM):** Safe on a local machine (1 thread, explicit `-Xmx1g`–`2g` cap, `captureFullEventLog = false` above `~1M` events).
  - **Phase 2–3 (Containers & K8s):** Public-repo GitHub Actions runners (`4 vCPUs / 16 GB RAM`, unlimited minutes) for automated `docker compose` / `Kind` tests, paired with **Play with Kubernetes** for interactive multi-node K8s/KEDA/chaos verification (and `.wslconfig` memory/CPU caps if testing locally via Docker Desktop).
  - **Phase 4 (10M/100M Benchmarks & Observability):** Dedicated Linux VM + remote Grafana Cloud dashboards to avoid saturating a local workstation.

### Stage 5 — Phase 2 Implementation, gRPC Barriers & Docker Smoke CI (Completed)
**What was built:**
- **Partitioned DES core (`sim-core`):** Added `PartitionExecutor`, `ScenarioSpec`, `RemoteEvent`, `PartitionSummaryData`, policy type enums, and `VM_RELEASE_ACK` so `N = 1` (shared Broker + Hosts on partition 0) and `N >= 2` (dedicated Broker on partition 0, sorted round-robin Hosts on `1..N-1`) execute identically.
- **gRPC & Protobuf contract (`sim-proto`):** Defined `SimulationCoordinatorService.RunSimulation` bi-directional streaming RPC in `cloudsim.engine.v1` using `io.github.ascopes:protobuf-maven-plugin`, paired with `ProtoCodec` and 10,000-event batch chunking.
- **Worker & Coordinator (`sim-worker`, `sim-coordinator`):** Implemented `PartitionWorkerSession`, `WorkerGrpcClient` (with startup retry backoff and idle reuse), `BarrierRunSession` (global `tStart` lower bound over worker queues + buffered events, duplicate/stale `WindowDone` rejection, missing-chunk timeout), and `CoordinatorGrpcService` (gang-scheduling + clean stream half-close).
- **Containerization & CI (`deploy/docker/`, `.github/workflows/ci.yml`):** Built multi-stage `jlink` Dockerfiles (`jdeps`-minimized Java 21 runtime on `debian:bookworm-slim` running as non-root `appuser`, skipping test compilation via `-Dmaven.test.skip=true` so coordinator builds cleanly without `sim-worker` test sources), `docker-compose.yml` (1 coordinator + 4 workers), and a `docker-compose-smoke` CI job.

**Verified test results (`mvn test` + CI):**
- `sim-core` (23 tests): `CoreUnitsAndOrderingTest` (9), `PartitionExecutorEquivalenceTest` (9 across `N = 1, 2, 4, 8` including full-log SHA-256 and placement rejections), `SimulationEngineTest` (4), `SimulationPropertiesTest` (1, 30 jqwik tries).
- `sim-worker` (2 tests): `PartitionWorkerSessionTest` (multi-chunk `WindowStart` reassembly, idempotent duplicate replay, batch chunking).
- `sim-coordinator` (9 tests): `BarrierProtocolAndFaultTest` (3 fake-worker, duplicate/stale frame, missing-chunk timeout, and worker disconnect tests) and `DistributedEquivalenceTest` (6 end-to-end Netty gRPC equivalence tests for `N = 1, 2, 4, 8` and sequential multi-run worker pooling).
- **CI `docker-compose-smoke`:** Verified building both `jlink` images and running a 4-worker distributed simulation end-to-end on GitHub Actions.

### Stage 6 — Phase 3 Implementation: Atomic Checkpointing, Crash Recovery & Kind + KEDA CI
**What changed during Phase 3 setup:**
- Play with Kubernetes (`labs.play-with-k8s.com`) was deprecated on March 1, 2026, so **GitHub Actions + Kind (`helm/kind-action@v1.15.1`) + Helm KEDA** is the automated Kubernetes chaos testbed (requiring zero local Docker or Kind setup).
- Added a lightweight coordinator HTTP API (`CoordinatorHttpServer`) exposing `/api/keda/demand`, `/metrics`, `/api/runs`, `/healthz`, and `/readyz` alongside gRPC so KEDA `metrics-api` scaling works directly in Phase 3 without waiting for a full Prometheus stack.

**What was built:**
- **Deterministic state snapshots & versioned checkpoint store (`sim-core`, `sim-proto`):** Added `PartitionSnapshot` / `exportSnapshot` / `restoreSnapshot` (capturing clock, event queue, Broker shadows, VMs, Cloudlets, `scheduleVersion`, and hash accumulators), `RestorePartition` / `RestoreAck` protobuf messages, `CheckpointCodec`, and atomic `FileCheckpointStore` (`worker-<p>-w<w>.ckpt`, post-routing `coord-buffers-w<w>.ckpt`, `global-marker-w<w>.json` committed last before pruning older windows).
- **Resilient worker lifecycle (`sim-worker`):** Updated `PartitionWorkerSession` and `WorkerGrpcClient` for `Checkpoint`/`RestorePartition`, periodic `Heartbeat` frames, `"TERMINATE"` fast-close handling, `WorkerHttpEndpoint` (`/healthz`, `/readyz`, `/drain` preStop hook), `PodDeletionCostUpdater` (patching `controller.kubernetes.io/pod-deletion-cost`), and coordinator-reconnect loop in `WorkerMain`.
- **Durable queue, recovery supervisor & KEDA demand (`sim-coordinator`):** Added `RunQueueStore` (`InMemoryRunQueueStore` + Jedis-backed `RedisRunQueueStore`), submit-time `1 <= N <= maxWorkerReplicas` guard, `sim_workers_demand` (`busy + pending + missingRecovery`), heartbeat timeout monitor, bounded `maxRecoveryAttempts` rollback in `BarrierRunSession`/`CoordinatorGrpcService`, incomplete-run recovery on coordinator restart, and `CoordinatorHttpServer`.
- **Kubernetes, KEDA & CI manifests (`deploy/k8s/`, `deploy/docker/`, `.github/workflows/ci.yml`):** Updated `jlink` images with `jdk.httpserver`, `java.net.http`, and `jdk.crypto.ec` (`USER 10001:10001`), created K8s manifests (Namespace, least-privilege RBAC, Redis, ReadWriteMany checkpoint PV/PVC, coordinator, worker, KEDA `ScaledObject`), and added the `k8s-chaos-smoke` CI job (baseline run, oversized-run `400` check, and mid-run `kubectl delete pod` chaos recovery equivalence check).

**Verified test results (`mvn -B test` — `46/46` tests passing):**
- `sim-core` (26 tests): `CoreUnitsAndOrderingTest` (9), `PartitionExecutorEquivalenceTest` (9), `PartitionSnapshotTest` (3 across `N = 1, 2, 4`), `SimulationEngineTest` (4), `SimulationPropertiesTest` (1, 30 jqwik tries).
- `sim-proto` (2 tests): `FileCheckpointStoreTest` (2 — binary round-trip, incomplete higher window ignored, old window pruning).
- `sim-worker` (4 tests): `PartitionWorkerSessionTest` (4 — chunking, duplicate replay, checkpoint/restore round-trip, `/healthz` + `/readyz` + `/drain`).
- `sim-coordinator` (14 tests): `BarrierProtocolAndFaultTest` (3), `DistributedEquivalenceTest` (6), `Phase3ChaosRecoveryTest` (5 — mid-run gRPC worker crash recovery matching baseline SHA-256 signature, submit-time `N > maxWorkerReplicas` rejection, heartbeat timeout recovery, HTTP `/api/keda/demand` + `/metrics` + `/api/runs`, and `maxRecoveryAttempts` exhaustion -> `FAILED`).

### Stage 7 — Phase 4A: Micrometer Observability, Prometheus & Grafana Dashboards
**What was built:**
- **Micrometer Prometheus registries (`sim-worker`, `sim-coordinator`):** Added `io.micrometer:micrometer-registry-prometheus` (`1.14.3`) in [WorkerMetrics.java](sim-worker/src/main/java/com/cloudsim/worker/WorkerMetrics.java) (exposed at `/metrics` on port `8081`: `sim_events_processed_total`, `sim_event_queue_depth`, `sim_window_duration_seconds`, `sim_clock_drift`, `sim_vm_allocation_efficiency`, `sim_vm_rejections_total`, `sim_checkpoint_duration_seconds`) and [CoordinatorMetrics.java](sim-coordinator/src/main/java/com/cloudsim/coordinator/CoordinatorMetrics.java) (exposed at `/metrics` on port `8080`, adding `sim_barrier_wait_seconds`, `sim_checkpoint_duration_seconds`, `sim_events_processed_total`, and live gauges bound with strong references). All histograms omit `run_id` labels to keep cardinality constant.
- **Prometheus & Grafana provisioning (`deploy/prometheus/`, `deploy/grafana/`, `deploy/k8s/`):** Added pod scrape annotations on `coordinator.yaml` and `worker.yaml`, Prometheus Kubernetes SD + `labeldrop` + p95 recording rules, Grafana datasource/dashboard provisioning YAML, and a 10-panel Grafana 11+ dashboard (`schemaVersion: 41`) covering worker demand, event throughput, barrier wait vs. compute p50/p95, queue depth, clock drift, VM efficiency, and checkpoint/recovery metrics.

**Verified test results (`mvn -B clean test` — `49/49` tests passing):**
- `sim-core` (26 tests), `sim-proto` (2 tests), `sim-worker` (5 tests including `WorkerMetricsTest`), `sim-coordinator` (16 tests including `ObservabilityArtifactsTest` validating schema/grid bounds/`histogram_quantile` grouping and `Phase3ChaosRecoveryTest` verifying coordinator histogram buckets and zero `run_id` cardinality leaks).

### Stage 8 — Phase 4B: Distributed Scaling Benchmarks & Lookahead Sensitivity
**What was built:**
- **Distributed benchmark harness (`sim-bench` & `sim-proto`):** Added [WorkloadTier.java](sim-bench/src/main/java/com/cloudsim/bench/WorkloadTier.java) (`SMOKE`, `SMALL` ~1M events, `MEDIUM` ~10M events, `LARGE` ~100M events with queueing utilization $\rho < 0.4$ to prevent quadratic `rescheduleActiveCloudlets` pileup), compact `WorkloadSpecProto` assignment + host-only worker partitioning in [ScenarioSpec.java](sim-core/src/main/java/com/cloudsim/core/partition/ScenarioSpec.java) & [ProtoCodec.java](sim-proto/src/main/java/com/cloudsim/proto/v1/ProtoCodec.java) (`64 MB` gRPC frames), [DistributedScalingBenchmark.java](sim-bench/src/main/java/com/cloudsim/bench/DistributedScalingBenchmark.java) (comparing `SimulationEngine` single-node baselines against distributed `N = 1, 2, 4, 8` gRPC workers while asserting core signature equivalence on every run), [BenchmarkReportFormatter.java](sim-bench/src/main/java/com/cloudsim/bench/BenchmarkReportFormatter.java) (Markdown tables, empirical Amdahl serial fraction $s$ calculation, CSV export, and Mermaid `xychart-beta` charts), and [ScalingBenchCliRunner.java](sim-bench/src/main/java/com/cloudsim/bench/ScalingBenchCliRunner.java).
- **Documentation & on-demand CI (`docs/benchmarks.md`, `.github/workflows/ci.yml`):** Documented benchmark methodology and CLI/CI usage, and added an optional `workflow_dispatch` `scaling-benchmark` CI job (`benchmark_tier`: `SMOKE` / `SMALL` / `MEDIUM`) publishing Markdown summaries and CSV artifacts via `actions/upload-artifact@v7`.

**Verified test & CI benchmark results (`mvn -B test` — `50/50` tests passing + GitHub Actions `SMALL`/`MEDIUM`):**
- `sim-core` (26), `sim-proto` (2), `sim-worker` (5), `sim-coordinator` (16), `sim-bench` (1 — `ScalingBenchmarkTest` verifying `N = 1, 2, 4` equivalence and lookahead window reduction).
- **CI `SMALL` (`1,000,096` events) & `MEDIUM` (`10,000,192` events):** All `18` `single-node` / `N = 1, 2, 4, 8` / lookahead (`25–250 ms`) runs matched single-node digests (`100%` equivalence), peaking at **`699k ev/s`** (`SMALL`, `50 ms` lookahead) and **`912k ev/s`** (`MEDIUM`, `100 ms` lookahead); full tables & Amdahl analysis are published in [docs/benchmarks.md](docs/benchmarks.md).

### Stage 9 — Phase 4C: Coordinator SSE & Next.js Control Plane Web UI
**What was built:**
- **Coordinator REST & SSE extensions (`sim-coordinator`):** Added `GET /api/cluster` (active/idle worker pods, roles, deletion costs, demand breakdown), `GET /api/runs`, `GET /api/runs/{id}/events` (throttled `text/event-stream` window progress & terminal completion events), and `POST /api/runs/{id}/cancel` in [CoordinatorHttpServer.java](sim-coordinator/src/main/java/com/cloudsim/coordinator/CoordinatorHttpServer.java), [CoordinatorGrpcService.java](sim-coordinator/src/main/java/com/cloudsim/coordinator/CoordinatorGrpcService.java), and [BarrierRunSession.java](sim-coordinator/src/main/java/com/cloudsim/coordinator/BarrierRunSession.java).
- **Control Plane Web UI (`sim-ui/`):** Built with Next.js App Router, TypeScript strict mode, Tailwind CSS v4 tokens, and self-hosted `IBM Plex Sans`/`IBM Plex Mono` (`next/font/local`): `/` (**Control plane** launcher, 8-slot worker demand gauge, live SSE barrier progress, `Workers` & `Recent runs`), `/benchmarks` (`5/5` parity table & archived `SMALL`/`MEDIUM` charts), and `/metrics` (live `sim_*` Prometheus scraper).
- **Verification & CI (`ControlPlaneHttpSseTest`, Playwright `ui-verify`):** Added JUnit HTTP/SSE tests (`sim-coordinator` `18/18` passing) and 6 Playwright desktop (`1440×900`) & mobile (`375×812`) checks against a live coordinator + 4-worker loopback harness (`UiTestHarnessMain`), wired into [.github/workflows/ci.yml](.github/workflows/ci.yml).

---

## Quickstart

Requires **JDK 21+**, **Maven 3.9+**, **Node.js 22+** (for `sim-ui/`), and optionally **Docker** for multi-container runs.

### 1. Run Java Tests & CLI Benchmarks

```bash
# Run all unit, determinism, equivalence, fault, HTTP/SSE, and benchmark tests
mvn test

# Run the Phase 1 CLI smoke benchmark with a capped heap
java -Xms256m -Xmx1g -XX:+UseG1GC \
  -cp "sim-bench/target/classes:sim-core/target/classes" \
  com.cloudsim.bench.Phase1CliRunner 42 250000

# Run a 4-worker distributed simulation via Docker Compose
docker compose -f deploy/docker/docker-compose.yml up \
  --build --abort-on-container-exit --exit-code-from coordinator
```

### 2. Run the Control Plane Web UI Locally (`sim-ui/`, No Docker Required)

**Terminal 1 — Package & start the lightweight local Coordinator + 4 Workers** (`8080` HTTP/SSE, `9090` gRPC):

*Windows PowerShell:*
```powershell
mvn -B -pl sim-coordinator -am -DskipTests package
$cp = "sim-coordinator/target/test-classes;sim-coordinator/target/classes;sim-worker/target/classes;sim-core/target/classes;sim-proto/target/classes;sim-coordinator/target/libs/*"
java -Xmx512m -cp $cp com.cloudsim.coordinator.UiTestHarnessMain 8080 9090 4
```

*Linux / macOS:*
```bash
mvn -B -pl sim-coordinator -am -DskipTests package
CP="sim-coordinator/target/test-classes:sim-coordinator/target/classes:sim-worker/target/classes:sim-core/target/classes:sim-proto/target/classes:sim-coordinator/target/libs/*"
java -Xmx512m -cp "$CP" com.cloudsim.coordinator.UiTestHarnessMain 8080 9090 4
```

**Terminal 2 — Start the Next.js Web UI (`http://localhost:3000`):**

*Windows PowerShell:*
```powershell
npm --prefix sim-ui install
$env:COORDINATOR_URL = "http://127.0.0.1:8080"
npm --prefix sim-ui run dev
```

*Linux / macOS:*
```bash
npm --prefix sim-ui install
COORDINATOR_URL=http://127.0.0.1:8080 npm --prefix sim-ui run dev
```

Open **`http://localhost:3000`** in your browser (use port `3000` for the UI—port `9090` is raw gRPC HTTP/2). For fast interactive runs in the **New run** form, set **Lookahead (µs)** to `25000` or `50000`.

### 3. Run Playwright UI Tests

With Terminal 1 and Terminal 2 running:
```bash
cd sim-ui
npx playwright test
```

---

## Git & PR Workflow

`main` is protected by a branch ruleset requiring a pull request and passing `build-and-test` CI checks:

```bash
git checkout -b <type>/<short-name>   # e.g. phase-2/grpc-barriers
# make and commit changes
git push -u origin <type>/<short-name>
# open Pull Request on GitHub -> wait for build-and-test -> merge into main
```

---

## Roadmap

- [x] **Phase 1:** Deterministic single-node DES core engine, schedulers, workload generator, 1M-event & 100-run determinism tests
- [x] **Phase 2:** `sim-proto` gRPC/Protobuf schemas, `sim-coordinator` barrier loop & routing, `sim-worker` partition execution, Docker multi-stage (`jlink`) images, `N = 1, 2, 4, 8` equivalence & fault tests, Docker Compose CI smoke run
- [x] **Phase 3:** Kubernetes manifests, Redis queue + KEDA `sim_workers_demand` scaling, atomic versioned checkpointing, coordinator/worker crash recovery & `Kind` chaos CI job
- [x] **Phase 4:** *(Completed — Part-wise)*
  - [x] **Part 4A:** Micrometer `PrometheusMeterRegistry` (`/metrics` on coordinator & workers), Prometheus scrape/recording rules, Grafana JSON dashboard (`cloudsim-overview.json`)
  - [x] **Part 4B:** `sim-bench` distributed scaling & lookahead sensitivity harness, `workflow_dispatch` CI runner, and [docs/benchmarks.md](docs/benchmarks.md)
  - [x] **Part 4C:** Coordinator SSE/cluster/cancel HTTP endpoints + Figma design system + Next.js App Router Control Plane Web UI (`sim-ui/`) verified with Playwright (`1440×900` & `375×812`)
