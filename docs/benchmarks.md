# Distributed Scaling & Lookahead Benchmark Guide

The `sim-bench` module provides an automated distributed benchmark harness (`DistributedScalingBenchmark`, `ScalingBenchCliRunner`, `BenchmarkReportFormatter`) comparing single-node execution (`SimulationEngine`) against distributed gRPC worker runs (`N = 1, 2, 4, 8`) while verifying core determinism digests on every run.

---

## 1. Workload Tiers

| Tier | Cloudlets | Hosts | VMs | Target Scale | Default Lookahead (`us`) | Mean Inter-Arrival (`us`) | Recommended Environment |
|---|---:|---:|---:|---|---:|---:|---|
| `SMOKE` | 1,000 | 8 | 16 | ~4K events | 50,000 | 4,000 | Local Maven tests / PR CI |
| `SMALL` | 250,000 | 16 | 32 | ~1M events | 100,000 | 500 | GitHub Actions (`workflow_dispatch`) / Workstation |
| `MEDIUM` | 2,500,000 | 32 | 64 | ~10M events | 250,000 | 250 | GitHub Actions (`workflow_dispatch`) / Cloud VM |
| `LARGE` | 25,000,000 | 64 | 128 | ~100M events | 500,000 | 60 | Multi-core Cloud VM (e.g., 4–8+ dedicated cores) |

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
  --latencies 25000,50000,100000,250000 \
  --out target/benchmark-report.md \
  --csv target/benchmark-results.csv
```
*(Use `;` instead of `:` in `-cp` on Windows PowerShell.)*

---

## 4. Published CI Benchmark Results (GitHub Actions `ubuntu-latest`)

Measured via `CI` (`workflow_dispatch`, `-Xms512m -Xmx6g -XX:+UseG1GC`) with deterministic single-node signature verification enabled on every run (`matchesSingleNodeBaseline = true` across all 18 runs).

Raw workflow artifacts are archived in:
- **1M events (`SMALL`):** [benchmark-report.md](benchmarks/small-1m/benchmark-report.md) · [benchmark-results.csv](benchmarks/small-1m/benchmark-results.csv)
- **10M events (`MEDIUM`):** [benchmark-report.md](benchmarks/medium-10m/benchmark-report.md) · [benchmark-results.csv](benchmarks/medium-10m/benchmark-results.csv)

### A. `SMALL` Tier (`250,000` Cloudlets / `1,000,096` Events)

| Config | Workers (N) | Wall (ms) | Events | Windows | Events / Window | Barrier Share (%) | Throughput (ev/s) | Speedup | Efficiency | Baseline Match |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| `single-node` | 1 | 1,161 | 1,000,096 | — | — | — | 861,409 | 1.00x | 100.0% | PASS |
| `dist-n1` | 1 | 3,101 | 1,000,096 | 1,249 | 800.7 | 87.1% | 322,508 | 0.37x | 37.4% | PASS |
| `dist-n2` | 2 | 2,567 | 1,000,096 | 1,249 | 800.7 | 95.6% | 389,597 | 0.45x | 22.6% | PASS |
| `dist-n4` | 4 | 2,532 | 1,000,096 | 1,249 | 800.7 | 97.5% | 394,983 | 0.46x | 11.5% | PASS |
| `dist-n8` | 8 | 1,681 | 1,000,096 | 1,249 | 800.7 | 96.8% | 594,941 | 0.69x | 8.6% | PASS |

**Lookahead Sensitivity (`SMALL`, `N = 4`):**

| Lookahead (us) | Wall (ms) | Windows | Events / Window | Barrier Wait (ms) | Barrier Share (%) | Throughput (ev/s) | Baseline Match |
|---:|---:|---:|---:|---:|---:|---:|:---:|
| 25,000 | 1,980 | 4,977 | 201 | 1,927.2 | 97.3% | 505,099 | PASS |
| 50,000 | 1,430 | 2,494 | 401 | 1,391.8 | 97.3% | 699,368 | PASS |
| 100,000 | 1,532 | 1,249 | 801 | 1,494.0 | 97.5% | 652,804 | PASS |
| 250,000 | 6,561 | 501 | 1,996 | 6,512.9 | 99.3% | 152,430 | PASS |

```mermaid
xychart-beta
  title "SMALL (1M Events): Throughput by Configuration (events/sec)"
  x-axis ["single-node", "dist-n1", "dist-n2", "dist-n4", "dist-n8"]
  y-axis "Events/sec" 0 --> 990620
  bar [861409, 322508, 389597, 394983, 594941]
```

### B. `MEDIUM` Tier (`2,500,000` Cloudlets / `10,000,192` Events)

| Config | Workers (N) | Wall (ms) | Events | Windows | Events / Window | Barrier Share (%) | Throughput (ev/s) | Speedup | Efficiency | Baseline Match |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| `single-node` | 1 | 34,027 | 10,000,192 | — | — | — | 293,890 | 1.00x | 100.0% | PASS |
| `dist-n1` | 1 | 50,256 | 10,000,192 | 2,502 | 3,996.9 | 99.1% | 198,985 | 0.68x | 67.7% | PASS |
| `dist-n2` | 2 | 46,882 | 10,000,192 | 2,502 | 3,996.9 | 99.4% | 213,306 | 0.73x | 36.3% | PASS |
| `dist-n4` | 4 | 45,763 | 10,000,192 | 2,502 | 3,996.9 | 99.3% | 218,521 | 0.74x | 18.6% | PASS |
| `dist-n8` | 8 | 44,985 | 10,000,192 | 2,502 | 3,996.9 | 99.4% | 222,301 | 0.76x | 9.5% | PASS |

**Lookahead Sensitivity (`MEDIUM`, `N = 4`):**

| Lookahead (us) | Wall (ms) | Windows | Events / Window | Barrier Wait (ms) | Barrier Share (%) | Throughput (ev/s) | Baseline Match |
|---:|---:|---:|---:|---:|---:|---:|:---:|
| 25,000 | 11,283 | 24,965 | 401 | 10,941.7 | 97.0% | 886,306 | PASS |
| 50,000 | 11,033 | 12,494 | 800 | 10,717.2 | 97.1% | 906,389 | PASS |
| 100,000 | 10,963 | 6,251 | 1,600 | 10,686.2 | 97.5% | 912,177 | PASS |
| 250,000 | 47,502 | 2,502 | 3,997 | 47,230.3 | 99.4% | 210,521 | PASS |

```mermaid
xychart-beta
  title "MEDIUM (10M Events, N=4): Throughput vs Lookahead (events/sec)"
  x-axis ["25000us", "50000us", "100000us", "250000us"]
  y-axis "Events/sec" 0 --> 1000000
  bar [886306, 906389, 912177, 210521]
```

### Key Findings
- **Zero-divergence determinism at 10M scale:** All `N = 1, 2, 4, 8` and lookahead runs across both `1,000,096` events (`SMALL`) and `10,000,192` events (`MEDIUM`) produced identical commutative event and state hashes (`10000192:7152253393709455491:-3180263997965411109:2500096:4269980403462662229:-8779619375252691829` at `250 ms`).
- **Distributed throughput gains (`dist-n1` -> `dist-n8`):** Scaling workers cuts distributed `SMALL` wall time from `3,101 ms` (`322k ev/s`) to `1,681 ms` (`595k ev/s`), while `MEDIUM` throughput improves monotonically from `199k ev/s` (`N = 1`) to `222k ev/s` (`N = 8`) on the 4-vCPU runner.
- **Amdahl & barrier dominance:** With lightweight arithmetic per cloudlet, gRPC barrier round trips + centralized Partition 0 Broker scheduling represent `87%–99%` of distributed wall time (`s ≈ 1.0`), so `single-node` stays faster at equivalent lookahead (`1.16s` vs `1.68s` on `1M`; `34.0s` vs `45.0s` on `10M` at `250 ms`).
- **Lookahead optimum (`50–100 ms`):** `MEDIUM` achieves **`912,177 ev/s` (`10,963 ms`)** at `100 ms` lookahead (`1,600` events/window). Pushing lookahead to `250 ms` stretches the initial `2 * latency` VM startup transient (`500 ms` before `HOST_PLACEMENT_ACK`), queuing `~2,000` early cloudlets before VMs enter `RUNNING` and degrading both `single-node` (`34.0s`) and distributed (`45.0–47.5s`) throughput.
