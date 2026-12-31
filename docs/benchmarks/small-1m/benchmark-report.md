# Cloud Simulation Engine — Scaling & Lookahead Benchmark Results

**Tier:** `SMALL` (250000 cloudlets, `latencyUs=100000` us, all distributed digests match single-node baseline: `true`)

## 1. Worker Scaling (`single-node` vs `N = 1, 2, 4, 8`)

| Config | Workers (N) | Wall (ms) | Events | Windows | Events / Window | Barrier Share (%) | Throughput (ev/s) | Speedup | Efficiency | Baseline Match |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| `single-node` | 1 | 1161 | 1,000,096 | 0 | 0.0 | 0.0% | 861,409 | 1.00x | 100.0% | PASS |
| `dist-n1` | 1 | 3101 | 1,000,096 | 1,249 | 800.7 | 87.1% | 322,508 | 0.37x | 37.4% | PASS |
| `dist-n2` | 2 | 2567 | 1,000,096 | 1,249 | 800.7 | 95.6% | 389,597 | 0.45x | 22.6% | PASS |
| `dist-n4` | 4 | 2532 | 1,000,096 | 1,249 | 800.7 | 97.5% | 394,983 | 0.46x | 11.5% | PASS |
| `dist-n8` | 8 | 1681 | 1,000,096 | 1,249 | 800.7 | 96.8% | 594,941 | 0.69x | 8.6% | PASS |

### Amdahl Bottleneck & Partitioning Analysis

- At `N = 8`, observed speedup over single-node is `0.69x` (barrier overhead share: `96.8%`).
- Implied serial + synchronization fraction `s ≈ 1.000` (Amdahl ceiling `1/s ≈ 1.00x`) driven by dedicated Partition 0 Broker scheduling and per-window gRPC barrier round trips.

```mermaid
xychart-beta
  title "Event Throughput by Configuration (events/sec)"
  x-axis ["single-node", "dist-n1", "dist-n2", "dist-n4", "dist-n8"]
  y-axis "Events/sec" 0 --> 990620
  bar [861409, 322508, 389597, 394983, 594941]
```

## 2. Lookahead Sensitivity (`networkLatencyTicks` vs Barrier Overhead)

| Lookahead (us) | Workers (N) | Wall (ms) | Windows | Events / Window | Barrier Wait (ms) | Barrier Share (%) | Throughput (ev/s) | Baseline Match |
|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| 25,000 | 4 | 1980 | 4,977 | 201 | 1927.2 | 97.3% | 505,099 | PASS |
| 50,000 | 4 | 1430 | 2,494 | 401 | 1391.8 | 97.3% | 699,368 | PASS |
| 100,000 | 4 | 1532 | 1,249 | 801 | 1494.0 | 97.5% | 652,804 | PASS |
| 250,000 | 4 | 6561 | 501 | 1,996 | 6512.9 | 99.3% | 152,430 | PASS |

```mermaid
xychart-beta
  title "Barrier Overhead Share (%) vs Lookahead (us)"
  x-axis ["25000us", "50000us", "100000us", "250000us"]
  y-axis "Barrier Share (%)" 0 --> 100
  line [97.3, 97.3, 97.5, 99.3]
```

