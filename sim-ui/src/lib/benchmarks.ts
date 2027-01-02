import { promises as fs } from "node:fs";
import path from "node:path";
import type { BenchmarkRow, BenchmarkTierData } from "./types";

const SMALL_FALLBACK_CSV = `label,tier,mode,workers,latency_us,wall_ms,events_processed,windows_completed,events_per_window,barrier_wait_ms,barrier_overhead_pct,throughput_eps,speedup_vs_single,parallel_efficiency,matches_single_node,signature
single-node,SMALL,SINGLE_NODE,1,100000,1161,1000096,0,0.00,0.00,0.00,861409.13,1.000,1.000,true,1000096:-8244815168355490115:4146961674738821891:250048:7835925032068191664:-1215358900044709366
dist-n1,SMALL,DISTRIBUTED_GRPC,1,100000,3101,1000096,1249,800.72,2700.19,87.07,322507.58,0.374,0.374,true,1000096:-8244815168355490115:4146961674738821891:250048:7835925032068191664:-1215358900044709366
dist-n2,SMALL,DISTRIBUTED_GRPC,2,100000,2567,1000096,1249,800.72,2454.11,95.60,389597.20,0.452,0.226,true,1000096:-8244815168355490115:4146961674738821891:250048:7835925032068191664:-1215358900044709366
dist-n4,SMALL,DISTRIBUTED_GRPC,4,100000,2532,1000096,1249,800.72,2468.53,97.49,394982.62,0.459,0.115,true,1000096:-8244815168355490115:4146961674738821891:250048:7835925032068191664:-1215358900044709366
dist-n8,SMALL,DISTRIBUTED_GRPC,8,100000,1681,1000096,1249,800.72,1627.11,96.79,594941.11,0.691,0.086,true,1000096:-8244815168355490115:4146961674738821891:250048:7835925032068191664:-1215358900044709366
lookahead-25000us,SMALL,DISTRIBUTED_GRPC,4,25000,1980,1000096,4977,200.94,1927.22,97.33,505098.99,0.392,0.098,true,1000096:-4778647858323479466:9032135451779691536:250048:-4783582517499861244:7126524355812083780
lookahead-50000us,SMALL,DISTRIBUTED_GRPC,4,50000,1430,1000096,2494,401.00,1391.81,97.33,699367.83,0.460,0.115,true,1000096:1416391589363603447:-5020141789291949743:250048:-4933552856559181915:6877643882524022241
lookahead-100000us,SMALL,DISTRIBUTED_GRPC,4,100000,1532,1000096,1249,800.72,1493.96,97.52,652804.18,0.607,0.152,true,1000096:-8244815168355490115:4146961674738821891:250048:7835925032068191664:-1215358900044709366
lookahead-250000us,SMALL,DISTRIBUTED_GRPC,4,250000,6561,1000096,501,1996.20,6512.94,99.27,152430.42,0.695,0.174,true,1000096:8992377644075717900:-7027108944197763582:250048:5720603399048553016:3864371678472040968`;

const MEDIUM_FALLBACK_CSV = `label,tier,mode,workers,latency_us,wall_ms,events_processed,windows_completed,events_per_window,barrier_wait_ms,barrier_overhead_pct,throughput_eps,speedup_vs_single,parallel_efficiency,matches_single_node,signature
single-node,MEDIUM,SINGLE_NODE,1,250000,34027,10000192,0,0.00,0.00,0.00,293889.91,1.000,1.000,true,10000192:7152253393709455491:-3180263997965411109:2500096:4269980403462662229:-8779619375252691829
dist-n1,MEDIUM,DISTRIBUTED_GRPC,1,250000,50256,10000192,2502,3996.88,49810.41,99.11,198985.04,0.677,0.677,true,10000192:7152253393709455491:-3180263997965411109:2500096:4269980403462662229:-8779619375252691829
dist-n2,MEDIUM,DISTRIBUTED_GRPC,2,250000,46882,10000192,2502,3996.88,46593.87,99.39,213305.58,0.726,0.363,true,10000192:7152253393709455491:-3180263997965411109:2500096:4269980403462662229:-8779619375252691829
dist-n4,MEDIUM,DISTRIBUTED_GRPC,4,250000,45763,10000192,2502,3996.88,45441.64,99.30,218521.34,0.744,0.186,true,10000192:7152253393709455491:-3180263997965411109:2500096:4269980403462662229:-8779619375252691829
dist-n8,MEDIUM,DISTRIBUTED_GRPC,8,250000,44985,10000192,2502,3996.88,44701.58,99.37,222300.59,0.756,0.095,true,10000192:7152253393709455491:-3180263997965411109:2500096:4269980403462662229:-8779619375252691829
lookahead-25000us,MEDIUM,DISTRIBUTED_GRPC,4,25000,11283,10000192,24965,400.57,10941.70,96.98,886306.12,0.516,0.129,true,10000192:208882104521994966:1387409644188469926:2500096:9128247859097521887:-1991284194088748265
lookahead-50000us,MEDIUM,DISTRIBUTED_GRPC,4,50000,11033,10000192,12494,800.40,10717.24,97.14,906389.20,0.698,0.174,true,10000192:3053215179865424559:257699773201642575:2500096:-6313360359222491672:3113015763341614284
lookahead-100000us,MEDIUM,DISTRIBUTED_GRPC,4,100000,10963,10000192,6251,1599.77,10686.22,97.48,912176.59,0.867,0.217,true,10000192:5235526876620445171:-5699733538789772871:2500096:-6730963814963926183:476401370116967559
lookahead-250000us,MEDIUM,DISTRIBUTED_GRPC,4,250000,47502,10000192,2502,3996.88,47230.34,99.43,210521.49,0.785,0.196,true,10000192:7152253393709455491:-3180263997965411109:2500096:4269980403462662229:-8779619375252691829`;

function parseBenchmarkCsv(csv: string): {
  scalingRows: BenchmarkRow[];
  lookaheadRows: BenchmarkRow[];
} {
  const lines = csv
    .trim()
    .split(/\r?\n/)
    .slice(1)
    .filter((line) => line.trim().length > 0);

  const rows: BenchmarkRow[] = lines.map((line) => {
    const parts = line.split(",");
    return {
      label: parts[0],
      tier: (parts[1] as "SMALL" | "MEDIUM") ?? "MEDIUM",
      mode: parts[2],
      workers: Number(parts[3]),
      latencyUs: Number(parts[4]),
      wallMs: Number(parts[5]),
      eventsProcessed: Number(parts[6]),
      windowsCompleted: Number(parts[7]),
      eventsPerWindow: Number(parts[8]),
      barrierWaitMs: Number(parts[9]),
      barrierOverheadPct: Number(parts[10]),
      throughputEps: Number(parts[11]),
      speedupVsSingle: Number(parts[12]),
      parallelEfficiency: Number(parts[13]),
      matchesSingleNode: parts[14] === "true",
      signature: parts[15] ?? "",
    };
  });

  return {
    scalingRows: rows.filter((r) => !r.label.startsWith("lookahead-")),
    lookaheadRows: rows.filter((r) => r.label.startsWith("lookahead-")),
  };
}

async function readCsvOrFallback(relativePath: string, fallback: string): Promise<string> {
  const candidates = [
    path.resolve(process.cwd(), "..", relativePath),
    path.resolve(process.cwd(), relativePath),
  ];
  for (const candidate of candidates) {
    try {
      return await fs.readFile(candidate, "utf-8");
    } catch {
      // Try next candidate
    }
  }
  return fallback;
}

export async function loadArchivedBenchmarks(): Promise<{
  small: BenchmarkTierData;
  medium: BenchmarkTierData;
}> {
  const [smallCsv, mediumCsv] = await Promise.all([
    readCsvOrFallback("docs/benchmarks/small-1m/benchmark-results.csv", SMALL_FALLBACK_CSV),
    readCsvOrFallback("docs/benchmarks/medium-10m/benchmark-results.csv", MEDIUM_FALLBACK_CSV),
  ]);

  const smallParsed = parseBenchmarkCsv(smallCsv);
  const mediumParsed = parseBenchmarkCsv(mediumCsv);

  return {
    small: {
      tier: "SMALL",
      cloudlets: 250_000,
      sourcePath: "docs/benchmarks/small-1m/benchmark-results.csv",
      scalingRows: smallParsed.scalingRows,
      lookaheadRows: smallParsed.lookaheadRows,
    },
    medium: {
      tier: "MEDIUM",
      cloudlets: 2_500_000,
      sourcePath: "docs/benchmarks/medium-10m/benchmark-results.csv",
      scalingRows: mediumParsed.scalingRows,
      lookaheadRows: mediumParsed.lookaheadRows,
    },
  };
}
