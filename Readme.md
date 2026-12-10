# Cloud Simulation Engine

A deterministic, distributed discrete-event simulator for cloud workloads (**Hosts**, **VMs**, and **Cloudlets**) written in **Java 21**, designed to run identically from single-node baselines (`N = 1`) up to distributed worker clusters (`N = 2, 4, 8`) on Kubernetes with Prometheus/Grafana observability.

> **Current Status:** Architecture finalized across two design reviews; **Phase 1 (Core Engine)** implemented and verified (`14/14` tests passing, including 1M+ event determinism). See [docs/architecture.md](docs/architecture.md) for the full technical specification.

---

## Repository Structure

```text
.
├── .github/
│   └── workflows/
│       └── ci.yml           # GitHub Actions CI (JDK 21, mvn test, Phase 1 CLI smoke run)
├── pom.xml                  # Maven multi-module parent (Java 21, JUnit 5, AssertJ, jqwik)
├── docs/
│   └── architecture.md      # System architecture, protocols, and determinism invariants
├── sim-proto/               # Protobuf schemas & generated gRPC stubs (Phase 2)
├── sim-core/                # Pure deterministic DES loop, domain entities, Broker LP, schedulers
├── sim-worker/              # Worker runtime, gRPC client, barrier execution, snapshots (Phase 2-3)
├── sim-coordinator/         # Long-lived gRPC server, Redis run queue, barriers, routing (Phase 2-3)
└── sim-bench/               # Seeded workload CLI & scaling benchmark harness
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

---

## Quickstart (Phase 1)

Requires **JDK 21+** and **Maven 3.9+**.

```bash
# Run all unit, golden-file, determinism, 1M-event, and jqwik property tests
mvn test

# Run the Phase 1 CLI smoke benchmark with a capped heap
java -Xms256m -Xmx1g -XX:+UseG1GC \
  -cp "sim-bench/target/classes:sim-core/target/classes" \
  com.cloudsim.bench.Phase1CliRunner 42 250000
```
*(On Windows PowerShell, use `;` instead of `:` in `-cp`.)*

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
- [ ] **Phase 2:** `sim-proto` gRPC/Protobuf schemas, `sim-coordinator` barrier loop & routing, `sim-worker` partition execution, Docker multi-stage (`jlink`) images, `N = 1, 2, 4` equivalence tests
- [ ] **Phase 3:** Kubernetes manifests, Redis queue + KEDA `sim_workers_demand` scaling, atomic versioned checkpointing, pod-kill chaos recovery tests
- [ ] **Phase 4:** Micrometer `/metrics`, Prometheus & Grafana JSON dashboards, `sim-bench` 1M/10M/100M scaling & Amdahl report, optional Control Plane REST/UI
