# Cloud Simulation Engine — Scaling & Lookahead Benchmark Results

**Tier:** `MEDIUM` (2500000 cloudlets, `latencyUs=250000` us, all distributed digests match single-node baseline: `true`)

## 1. Worker Scaling (`single-node` vs `N = 1, 2, 4, 8`)

| Config | Workers (N) | Wall (ms) | Events | Windows | Events / Window | Barrier Share (%) | Throughput (ev/s) | Speedup | Efficiency | Baseline Match |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| `single-node` | 1 | 34027 | 10,000,192 | 0 | 0.0 | 0.0% | 293,890 | 1.00x | 100.0% | PASS |
| `dist-n1` | 1 | 50256 | 10,000,192 | 2,502 | 3996.9 | 99.1% | 198,985 | 0.68x | 67.7% | PASS |
| `dist-n2` | 2 | 46882 | 10,000,192 | 2,502 | 3996.9 | 99.4% | 213,306 | 0.73x | 36.3% | PASS |
| `dist-n4` | 4 | 45763 | 10,000,192 | 2,502 | 3996.9 | 99.3% | 218,521 | 0.74x | 18.6% | PASS |
| `dist-n8` | 8 | 44985 | 10,000,192 | 2,502 | 3996.9 | 99.4% | 222,301 | 0.76x | 9.5% | PASS |

### Amdahl Bottleneck & Partitioning Analysis

- At `N = 8`, observed speedup over single-node is `0.76x` (barrier overhead share: `99.4%`).
- Implied serial + synchronization fraction `s ≈ 1.000` (Amdahl ceiling `1/s ≈ 1.00x`) driven by dedicated Partition 0 Broker scheduling and per-window gRPC barrier round trips.

```mermaid
xychart-beta
  title "Event Throughput by Configuration (events/sec)"
  x-axis ["single-node", "dist-n1", "dist-n2", "dist-n4", "dist-n8"]
  y-axis "Events/sec" 0 --> 337973
  bar [293890, 198985, 213306, 218521, 222301]
```

## 2. Lookahead Sensitivity (`networkLatencyTicks` vs Barrier Overhead)

| Lookahead (us) | Workers (N) | Wall (ms) | Windows | Events / Window | Barrier Wait (ms) | Barrier Share (%) | Throughput (ev/s) | Baseline Match |
|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| 25,000 | 4 | 11283 | 24,965 | 401 | 10941.7 | 97.0% | 886,306 | PASS |
| 50,000 | 4 | 11033 | 12,494 | 800 | 10717.2 | 97.1% | 906,389 | PASS |
| 100,000 | 4 | 10963 | 6,251 | 1,600 | 10686.2 | 97.5% | 912,177 | PASS |
| 250,000 | 4 | 47502 | 2,502 | 3,997 | 47230.3 | 99.4% | 210,521 | PASS |

```mermaid
xychart-beta
  title "Barrier Overhead Share (%) vs Lookahead (us)"
  x-axis ["25000us", "50000us", "100000us", "250000us"]
  y-axis "Barrier Share (%)" 0 --> 100
  line [97.0, 97.1, 97.5, 99.4]
```

