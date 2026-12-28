# Distributed Scaling & Lookahead Benchmark Guide

The `sim-bench` module provides an automated distributed benchmark harness (`DistributedScalingBenchmark`, `ScalingBenchCliRunner`, `BenchmarkReportFormatter`) comparing single-node execution (`SimulationEngine`) against distributed gRPC worker runs (`N = 1, 2, 4, 8`) while verifying core determinism digests on every run.

---

## 1. Workload Tiers

| Tier | Cloudlets | Hosts | VMs | Target Scale | Default Lookahead (`us`) | Mean Inter-Arrival (`us`) | Recommended Environment |
|---|---:|---:|---:|---|---:|---:|---|
| `SMOKE` | 1,000 | 8 | 16 | ~4K events | 50,000 | 4,000 | Local Maven tests / PR CI |
| `SMALL` | 250,000 | 16 | 32 | ~1M events | 100,000 | 1,000 | GitHub Actions (`workflow_dispatch`) / Workstation |
| `MEDIUM` | 2,500,000 | 32 | 64 | ~10M events | 250,000 | 400 | GitHub Actions (`workflow_dispatch`) / Cloud VM |
| `LARGE` | 25,000,000 | 64 | 128 | ~100M events | 500,000 | 150 | Multi-core Cloud VM (e.g., 4–8+ dedicated cores) |

> `captureFullEventLog` is always `false` during scaling benchmarks to avoid unbounded debug event list growth at 1M–100M scale. Determinism is still enforced via commutative event-set digests (`eventCount`, `eventHashXor`, `eventHashSum`) and final entity-state digests (`entityCount`, `stateHashXor`, `stateHashSum`).

---

## 2. Metrics & Analytical Model

For every `(tier, workerCount, latencyUs)` point, `DistributedScalingBenchmark` records:

- **Wall-clock duration (`wallMs`)** & **Throughput (`eventsProcessed / wallSec`)**
- **Barrier synchronization overhead:** total `sim_barrier_wait_seconds` timer sum divided by total wall-clock run duration (`barrierOverheadPercent`)
- **Window density (`sim_events_per_window`):** average events executed per barrier round trip
- **Speedup & Efficiency:** $S(N) = \frac{T_{\text{single}}}{T(N)}$ and $E(N) = \frac{S(N)}{N}$
- **Empirical Amdahl serial fraction:** estimated from multi-worker speedup as

$$
s \approx \frac{\frac{1}{S(N)} - \frac{1}{N}}{1 - \frac{1}{N}}, \qquad S_{\max} \approx \frac{1}{s}
$$

Two architectural properties govern $s$:
1. **Partition 0 Broker serialization:** Global Poisson arrivals, shadow capacity checks, VM placement, and Cloudlet scheduling all execute on Partition 0 (`workerCount >= 2` dedicates Partition 0 to the Broker and maps Hosts round-robin across `1..N-1`).
2. **Barrier round-trip density (`lookahead <= networkLatencyTicks`):** Lowering `networkLatencyTicks` increases window count linearly and amplifies coordinator gRPC round-trip overhead; raising `networkLatencyTicks` batches more local events into each barrier window (`sim_events_per_window` increases), cutting barrier share substantially.

---

## 3. Running Benchmarks Safely

### Option A — GitHub Actions On-Demand (`workflow_dispatch`, Safe for Local PC)
Trigger the **`CI`** workflow manually from the GitHub Actions tab and select `benchmark_tier` (`SMOKE`, `SMALL` for 1M, or `MEDIUM` for 10M). The `scaling-benchmark` job executes on `ubuntu-latest`, publishes the Markdown tables and Mermaid `xychart-beta` charts in the workflow summary, and uploads `benchmark-report.md` and `benchmark-results.csv` as artifacts.

### Option B — CLI Runner (Dedicated VM or Capped Local JVM)

```bash
mvn -B -pl sim-bench -am -Dmaven.test.skip=true package

java -Xms256m -Xmx2g -XX:+UseG1GC \
  -cp "sim-bench/target/classes:sim-bench/target/libs/*" \
  com.cloudsim.bench.ScalingBenchCliRunner \
  --tier SMALL \
  --workers 1,2,4,8 \
  --latencies 1000,5000,10000,50000,200000 \
  --out target/benchmark-report.md \
  --csv target/benchmark-results.csv
```
*(Use `;` instead of `:` in `-cp` on Windows PowerShell.)*
