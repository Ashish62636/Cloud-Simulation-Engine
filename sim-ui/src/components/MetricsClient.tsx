"use client";

import { useState } from "react";
import { TopHeader } from "./TopHeader";
import type { ClusterSnapshot } from "@/lib/types";

export interface MetricsClientProps {
  cluster: ClusterSnapshot;
  initialRawMetrics: string;
}

interface ParsedMetric {
  name: string;
  help: string;
  value: string;
}

function parsePrometheusSample(raw: string): ParsedMetric[] {
  const helpMap = new Map<string, string>();
  const rows: ParsedMetric[] = [];
  for (const line of raw.split(/\r?\n/)) {
    if (line.startsWith("# HELP ")) {
      const rest = line.slice(7);
      const sp = rest.indexOf(" ");
      if (sp > 0) {
        helpMap.set(rest.slice(0, sp), rest.slice(sp + 1));
      }
      continue;
    }
    if (!line || line.startsWith("#")) {
      continue;
    }
    const idx = line.lastIndexOf(" ");
    if (idx <= 0) continue;
    const key = line.slice(0, idx);
    const baseName = key.includes("{") ? key.slice(0, key.indexOf("{")) : key;
    if (!baseName.startsWith("sim_")) continue;
    rows.push({
      name: key,
      help: helpMap.get(baseName) ?? "",
      value: line.slice(idx + 1),
    });
  }
  return rows;
}

export function MetricsClient({
  cluster,
  initialRawMetrics,
}: MetricsClientProps) {
  const [raw, setRaw] = useState(initialRawMetrics);
  const [refreshing, setRefreshing] = useState(false);

  async function handleRefresh() {
    setRefreshing(true);
    try {
      const res = await fetch("/api/metrics", { cache: "no-store" });
      if (res.ok) {
        const data = (await res.json()) as { raw?: string };
        if (typeof data.raw === "string") {
          setRaw(data.raw);
        }
      }
    } finally {
      setRefreshing(false);
    }
  }

  const simMetrics = parsePrometheusSample(raw);

  return (
    <div className="min-h-screen bg-bg-canvas text-text-primary flex flex-col">
      <TopHeader
        connected={cluster.connected}
        workersConnected={cluster.workersConnected}
        maxWorkerReplicas={cluster.maxWorkerReplicas}
      />

      <main className="max-w-7xl w-full mx-auto px-4 sm:px-6 lg:px-8 py-7 flex flex-col gap-6">
        <div className="flex flex-wrap items-center justify-between gap-4 border-b border-border-subtle pb-4">
          <div>
            <h1 className="text-2xl font-semibold text-text-primary">
              Prometheus /metrics
            </h1>
            <p className="text-xs text-text-secondary">
              Micrometer exposition scraped by Prometheus & KEDA (`sim_*` metrics).
            </p>
          </div>
          <button
            type="button"
            disabled={refreshing}
            onClick={() => void handleRefresh()}
            className="h-11 px-4 rounded border border-border-strong text-sm font-medium text-text-primary hover:border-text-secondary cursor-pointer disabled:opacity-50"
          >
            {refreshing ? "Refreshing..." : "Scrape now"}
          </button>
        </div>

        <div className="overflow-x-auto">
          <table className="w-full border-collapse text-sm">
            <thead>
              <tr className="border-b border-border-subtle text-left text-xs font-medium text-text-secondary">
                <th className="py-2.5 pr-4 whitespace-nowrap">Metric</th>
                <th className="py-2.5 pr-4 whitespace-nowrap">Description</th>
                <th className="py-2.5 text-right whitespace-nowrap">Value</th>
              </tr>
            </thead>
            <tbody>
              {simMetrics.length === 0 ? (
                <tr className="border-b border-border-subtle text-text-secondary">
                  <td colSpan={3} className="py-3 text-sm">
                    Coordinator unreachable or no `sim_*` samples emitted yet.
                  </td>
                </tr>
              ) : (
                simMetrics.map((m) => (
                  <tr key={m.name} className="border-b border-border-subtle">
                    <td className="py-2.5 pr-4 font-mono text-xs text-accent-telemetry whitespace-nowrap">
                      {m.name}
                    </td>
                    <td className="py-2.5 pr-4 text-xs text-text-secondary">
                      {m.help || "—"}
                    </td>
                    <td className="py-2.5 text-right font-mono text-xs text-text-primary whitespace-nowrap">
                      {m.value}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </main>
    </div>
  );
}
