# Cloud Simulation Engine — System Architecture & Execution Design

This document defines the detailed architecture, data contracts, determinism invariants, and failure-recovery protocols for the Distributed Cloud Simulation Engine (see [cloud-simulation-engine-plan.md](../cloud-simulation-engine-plan.md)).

---

## 1. High-Level Architecture & Plane Separation

A **single long-lived `sim-coordinator` service** embeds the Control Plane (run queue, run manager, gang scheduler) and the Compute Coordinator (time-window barriers, cross-partition routing, global checkpoint index). The run queue is backed by **Redis**, and **KEDA** scales the `sim-worker` pool *between* runs by watching total worker demand (`sim_workers_demand`).

```mermaid
flowchart TD
    Client["CLI / Config Runner / sim-bench (REST/UI deferred to Phase 4)"] -->|"Submit Run (validate N <= maxWorkerReplicas)"| Coord["sim-coordinator (gRPC Server + Run Manager)"]
    Coord <-->|"Persists Run Queue & State"| Redis["Redis (Pending Run Queue + Metadata)"]
    KEDA["KEDA ScaledObject"] -->|"Watches sim_workers_demand = busy + pending + recovering"| Prom["Prometheus / Redis Scaler"]
    KEDA -->|"Scales Pool (stabilization window + pod-deletion-cost)"| Pool["sim-worker Pool"]
    W0["sim-worker (gRPC Client)"] <-->|"gRPC Bi-Di Stream (cloudsim.engine.v1)"| Coord
    W1["sim-worker (gRPC Client)"] <-->|"gRPC Bi-Di Stream (cloudsim.engine.v1)"| Coord
    WN["sim-worker (gRPC Client)"] <-->|"gRPC Bi-Di Stream (cloudsim.engine.v1)"| Coord
    W0 -->|"worker-0-wN.ckpt"| Store["Checkpoint Store (Shared Volume / MinIO)"]
    W1 -->|"worker-1-wN.ckpt"| Store
    WN -->|"worker-p-wN.ckpt"| Store
    Coord -->|"coord-buffers-wN.ckpt + global-marker-wN.json"| Store
    W0 -->|"/metrics"| Prom
    W1 -->|"/metrics"| Prom
    WN -->|"/metrics"| Prom
    Coord -->|"/metrics"| Prom
    Prom -->|"PromQL"| Grafana["Grafana Dashboards"]
```

### Core Architectural Rules
1. **Submit-Time Validation:** `sim-coordinator` rejects runs whose requested `N` exceeds `maxWorkerReplicas` (or `N < 1`) immediately at submit time so an impossible run can never starve smaller runs at the head of the Redis queue.
2. **Fixed `N` Workers Per Run (Gang-Scheduling):** Pooled workers start idle with no `runId` and register with `sim-coordinator`. Once `N` idle workers are registered for the head run in Redis, the coordinator assigns `runId` and `partitionId` to each worker. Workers never join or leave mid-run.
3. **Total-Demand KEDA Metric & Scale-Down Protection:**
   - KEDA scales on **`sim_workers_demand = busyWorkers + pendingWorkersNeeded + recoveringWorkersNeeded`** (summing `N` across active, pending, and crash-recovering runs). Because active runs keep their `N` workers in `busyWorkers`, desired replicas never drop below busy capacity while a run is executing.
   - Workers run with a dedicated `ServiceAccount` granted `patch` on `pods` so they set `controller.kubernetes.io/pod-deletion-cost` (`1000000` while busy, `-10` while idle), paired with a `preStop` drain hook, an appropriate `terminationGracePeriodSeconds`, and a KEDA scale-down stabilization window.
4. **Long-Lived Coordinator Persistence:** `sim-coordinator` persists the pending queue and active run metadata in Redis and checkpoints its inbound buffers + global markers to the Checkpoint Store.
5. **CLI/Config First, Web UI Deferred:** Phase 1–3 runs are submitted via CLI or YAML/JSON config (`sim-bench` / coordinator CLI). REST, SSE, and the Figma/Playwright Web UI are deferred to Phase 4.
6. **Single-Node Equivalence:** Running `sim-core` in-process (`N = 1`) and running `N = 2, 4, 8` workers via `sim-coordinator` must produce the exact same event signature and final-state digest for any given `runSeed` and workload config.

---

## 2. Multi-Module Project Layout

| Module | Responsibility | Forbidden Dependencies |
|---|---|---|
| `sim-proto` | `.proto` contracts (`cloudsim.engine.v1`) + generated Java/gRPC stubs | Simulation logic |
| `sim-core` | Pure deterministic DES loop, `SimClock`, `SimUnits`, `Event`, `EntityRegistry`, domain entities, Broker LP, schedulers, RNG, commutative event & state hashers | Network, gRPC, threads, HTTP |
| `sim-worker` | gRPC client dialing `sim-coordinator`; registers idle, accepts `AssignPartition` / `RestorePartition`; local DES loop; chunked batch sender; atomic versioned checkpointing; `/metrics` | Direct worker-to-worker RPC |
| `sim-coordinator` | gRPC server + embedded Run Manager (Redis-backed); submit validation; gang-scheduling; deterministic host partitioning; barrier loop; event routing; atomic coordinator checkpointing; `/metrics` | Direct DES entity mutation |
| `sim-bench` | Seeded workload generators, CLI/config runner, benchmark harness (1M / 10M / 100M events), speedup & barrier-overhead reporter | Cluster-internal state |

---

## 3. Core DES Engine & Determinism (`sim-core`)

### 3.1 Units, Integer Arithmetic, and Configurable Unconditional Latency
- **Time unit:** Pinned in `SimUnits.TICKS_PER_SECOND = 1_000_000L` (1 tick = **1 microsecond**). All timestamps and durations are `long` ticks; floating-point time is never used in event scheduling.
- **Integer rounding:** Defined once in `SimUnits.computeExecutionTicks(long remainingMi, long mips)`:
  - `finishTicks = ceil(remainingMi * 1_000_000L / mips)`.
  - Uses `Math.multiplyExact(remainingMi, TICKS_PER_SECOND)` with a `BigInteger` fallback on `ArithmeticException` (protects against signed `long` overflow when `remainingMi > ~9.22 × 10^12` MI).
- **Configurable Unconditional Broker ↔ Host Latency:**
  - `networkLatencyTicks` is a **per-run configuration parameter** (`RunConfig`, validated `>= 1L`, default `10_000L` us = 10 ms; tunable so windows hold many events).
  - **Every** Broker ↔ Host interaction (placement request, ack, reject, cloudlet dispatch, cloudlet completion, VM destroy/release) **must** carry `delay >= networkLatencyTicks`, **even when both entities reside in the same partition (such as `N = 1`)**.

### 3.2 Logical Entity IDs, Broker LP, and `N = 1` vs `N >= 2` Partitioning
- All entities use **`long` logical IDs** backed by an `EntityRegistry` lookup table (`long id <-> String name`):
  - `0L` (`BROKER_ENTITY_ID`): **Broker / Datacenter Logical Process (LP)**
  - `1L .. H`: `Host` entities (ordered)
  - `H+1 ..`: `Vm` and `Cloudlet` entities
- **Partitioning Rule (`N = 1` vs `N >= 2`):**
  - **When `N = 1`:** Everything (Broker LP + all `H` Hosts) runs in **partition `0`**.
  - **When `N >= 2`:** **Partition `0` is dedicated to the Broker LP**, and `numHostPartitions = N - 1`. Sorted `Host` IDs `1..H` are assigned via round-robin with a `+1` offset: `hostPartition = 1 + (int) ((hostEntityId - 1) % (N - 1))`.

### 3.3 Domain Lifecycles & Optimistic Placement Race Handling
- **VM:** `CREATED -> PLACED -> RUNNING -> DESTROYED`, plus `PLACED -> REJECTED` when a Host's final admission check rejects a concurrent or stale placement request.
- **Cloudlet:** `SUBMITTED -> QUEUED -> EXECUTING -> DONE`.

### 3.4 Lazy Event Cancellation & Dual Verification Signature
- Mutable execution slots keep a monotonic `long scheduleVersion`; finish events carry `expectedVersion` and are discarded on mismatch.
- Ordering key: `(timestampUs, sourceEntityId, perEntitySeq)` — never `partitionId`.
- RNG seeding: `SplittableRandom` derived from `(runSeed, entityId)` — never `partitionId`.
- Verification signature: commutative `(eventCount, eventHashXor, eventHashSum)` **plus** commutative final-state digest `(entityCount, stateHashXor, stateHashSum)` (and optional sort-merge full-log SHA-256 for small debug runs).

---

## 4. Distributed Time-Window Barrier Protocol (`sim-coordinator` ↔ `sim-worker`)

- `sim-coordinator` is the **gRPC server**; `sim-worker` pods are **gRPC clients** on `rpc RunSimulation(stream WorkerMessage) returns (stream CoordinatorMessage)` (`cloudsim.engine.v1`).
- Batches are chunked at `<= 10,000` events per frame with `(window_id, attempt_id, chunk_index, is_last_chunk)`.
- `tStart = min(workerNextLocalTimes, minBufferedEventTime)`, `tEnd = tStart + lookahead`.

---

## 5. Atomic Versioned Checkpointing & Failure Recovery (Phase 3)

- **Worker snapshot (`worker-<p>-w<w>.ckpt`):** `runId`, `partitionId`, `windowId`, `SimClock`, `PriorityQueue<Event>`, entity states (+ Broker shadow capacity table if `partitionId == 0`), per-entity RNG states, `perEntitySeq`, `scheduleVersion`, and hash accumulators.
- **Coordinator snapshot (`coord-buffers-w<w>.ckpt`):** Snapshotted **after** routing window `w`'s `WindowDone` batches; holds all per-partition inbound buffers + run metadata.
- **Commit & GC:** `global-marker-w<w>.json` commits last via `.tmp` rename; files from `< w` are deleted only after marker commit.
- **Failure recovery:** Heartbeat + `windowTimeoutMs` detect crashes; `recoveryAttempts` capped by `maxRecoveryAttempts`. Replaced workers register `IDLE` and load by assigned `partitionId`; on coordinator restart, workers drop streams, re-register `IDLE`, and the coordinator reloads Redis + latest `global-marker-w<w>.json` and issues `RestorePartition`.

---

## 6. Observability & Metrics Map (Phase 4)

Metrics exposed at `/metrics` via Micrometer (`PrometheusMeterRegistry`): `sim_events_processed_total`, `sim_events_per_window`, `sim_event_queue_depth`, `sim_window_duration_seconds`, `sim_barrier_wait_seconds`, `sim_clock_drift`, `sim_vm_allocation_efficiency`, `sim_vm_rejections_total`, `sim_checkpoint_duration_seconds`, `sim_workers_demand`.

---

## 7. Deferred Scope (Phase 4 Stretch Goal)
- HTTP REST + SSE on `sim-coordinator` and the Next.js Web UI designed in Figma and verified via Playwright per [AGENTS.md](../AGENTS.md) are deferred to Phase 4.
