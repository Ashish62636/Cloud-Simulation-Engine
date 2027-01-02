"use client";

import { useState } from "react";
import { TopHeader } from "./TopHeader";
import { StatusIndicator } from "./StatusIndicator";
import type { BenchmarkTierData, ClusterSnapshot } from "@/lib/types";

export interface BenchmarksClientProps {
  cluster: ClusterSnapshot;
  small: BenchmarkTierData;
  medium: BenchmarkTierData;
}

function splitSignature(sig: string): {
  events: string;
  eventXor: string;
  stateSummary: string;
} {
  const parts = sig.split(":");
  if (parts.length < 6) {
    return { events: "-", eventXor: sig, stateSummary: "-" };
  }
  return {
    events: Number(parts[0]).toLocaleString(),
    eventXor: parts[1],
    stateSummary: `${parts[4]} / ${parts[5]}`,
  };
}

export function BenchmarksClient({
  cluster,
  small,
  medium,
}: BenchmarksClientProps) {
  const [tier, setTier] = useState<"MEDIUM" | "SMALL">("MEDIUM");
  const activeData = tier === "MEDIUM" ? medium : small;

  const scalingMax = Math.max(
    1,
    ...activeData.scalingRows.map((r) => r.throughputEps)
  );
  const lookaheadMax = Math.max(
    1,
    ...activeData.lookaheadRows.map((r) => r.throughputEps)
  );
  const scalingLookaheadUs = activeData.scalingRows[0]?.latencyUs ?? 250_000;
  const peakLookahead = activeData.lookaheadRows.reduce((best, cur) =>
    cur.throughputEps > best.throughputEps ? cur : best
  );
  const otherTier = tier === "MEDIUM" ? small : medium;
  const otherPeak = otherTier.lookaheadRows.reduce((best, cur) =>
    cur.throughputEps > best.throughputEps ? cur : best
  );

  const matchingCount = activeData.scalingRows.filter(
    (r) => r.matchesSingleNode
  ).length;

  return (
    <div className="min-h-screen bg-bg-canvas text-text-primary flex flex-col">
      <TopHeader
        connected={cluster.connected}
        workersConnected={cluster.workersConnected}
        maxWorkerReplicas={cluster.maxWorkerReplicas}
      />

      <main className="max-w-7xl w-full mx-auto px-4 sm:px-6 lg:px-8 py-7 flex flex-col gap-7">
        {/* Parity Table */}
        <section className="flex flex-col gap-2.5">
          <div className="flex flex-wrap items-center justify-between gap-4">
            <h1 className="text-2xl font-semibold text-text-primary">
              {matchingCount} of {activeData.scalingRows.length} configurations
              produce the same signature
            </h1>

            <div className="flex items-center gap-2">
              <button
                type="button"
                onClick={() => setTier("SMALL")}
                className={`h-11 px-4 rounded text-sm font-medium border cursor-pointer ${
                  tier === "SMALL"
                    ? "bg-bg-surface border-accent-telemetry text-text-primary"
                    : "bg-transparent border-border-strong text-text-primary hover:border-text-secondary"
                }`}
              >
                Small, 1M
              </button>
              <button
                type="button"
                onClick={() => setTier("MEDIUM")}
                className={`h-11 px-4 rounded text-sm font-medium border cursor-pointer ${
                  tier === "MEDIUM"
                    ? "bg-bg-surface border-accent-telemetry text-text-primary"
                    : "bg-transparent border-border-strong text-text-primary hover:border-text-secondary"
                }`}
              >
                Medium, 10M
              </button>
            </div>
          </div>

          <p className="text-xs text-text-secondary">
            Event count and commutative event/state hashes are compared against{" "}
            <span className="font-mono text-text-primary">single-node</span>.
            Source:{" "}
            <span className="font-mono text-text-primary">
              {activeData.sourcePath}
            </span>
          </p>

          <div className="overflow-x-auto pt-1">
            <table className="w-full border-collapse text-sm">
              <thead>
                <tr className="border-b border-border-subtle text-left text-xs font-medium text-text-secondary">
                  <th className="py-2.5 pr-4 whitespace-nowrap">Config</th>
                  <th className="py-2.5 pr-4 text-right whitespace-nowrap">
                    Workers
                  </th>
                  <th className="py-2.5 pr-4 text-right whitespace-nowrap">
                    Events
                  </th>
                  <th className="py-2.5 pr-4 whitespace-nowrap">
                    Event hash (XOR)
                  </th>
                  <th className="py-2.5 pr-4 whitespace-nowrap">
                    State hash (XOR / sum)
                  </th>
                  <th className="py-2.5 pr-4 text-right whitespace-nowrap">
                    Wall time
                  </th>
                  <th className="py-2.5 pr-4 text-right whitespace-nowrap">
                    Cloudlets
                  </th>
                  <th className="py-2.5 whitespace-nowrap">Parity</th>
                </tr>
              </thead>
              <tbody>
                {activeData.scalingRows.map((row) => {
                  const sig = splitSignature(row.signature);
                  return (
                    <tr
                      key={row.label}
                      className="border-b border-border-subtle"
                    >
                      <td className="py-2.5 pr-4 font-mono whitespace-nowrap">
                        {row.label}
                      </td>
                      <td className="py-2.5 pr-4 text-right font-mono whitespace-nowrap">
                        {row.workers}
                      </td>
                      <td className="py-2.5 pr-4 text-right font-mono whitespace-nowrap">
                        {row.eventsProcessed.toLocaleString()}
                      </td>
                      <td className="py-2.5 pr-4 font-mono text-xs text-text-primary whitespace-nowrap">
                        {sig.eventXor}
                      </td>
                      <td className="py-2.5 pr-4 font-mono text-xs text-text-secondary whitespace-nowrap">
                        {sig.stateSummary}
                      </td>
                      <td className="py-2.5 pr-4 text-right font-mono whitespace-nowrap">
                        {row.wallMs.toLocaleString()} ms
                      </td>
                      <td className="py-2.5 pr-4 text-right font-mono whitespace-nowrap">
                        {activeData.cloudlets.toLocaleString()}
                      </td>
                      <td className="py-2.5 whitespace-nowrap">
                        {row.label === "single-node" ? (
                          <span className="text-sm text-text-secondary">
                            Baseline
                          </span>
                        ) : row.matchesSingleNode ? (
                          <StatusIndicator status="COMPLETED" labelOverride="Match" />
                        ) : (
                          <StatusIndicator status="FAILED" labelOverride="Mismatch" />
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </section>

        {/* Throughput charts */}
        <section className="flex flex-col gap-5 pt-2">
          <h2 className="text-base font-semibold text-text-primary">
            Archived CI benchmarks
          </h2>

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-12">
            {/* Worker scaling chart */}
            <div className="flex flex-col gap-3.5">
              <div className="flex flex-col gap-1">
                <h3 className="text-base font-semibold text-text-primary">
                  Throughput by worker count
                </h3>
                <p className="text-xs text-text-secondary">
                  {tier === "MEDIUM" ? "10M events" : "1M events"},{" "}
                  {scalingLookaheadUs.toLocaleString()} µs lookahead
                </p>
              </div>

              <div className="flex flex-col gap-3.5">
                {activeData.scalingRows.map((row) => {
                  const pct = (row.throughputEps / scalingMax) * 100;
                  const isSingle = row.label === "single-node";
                  return (
                    <div key={row.label} className="flex flex-col gap-1.5">
                      <div className="flex justify-between text-xs">
                        <span className="font-mono text-text-primary">
                          {row.label}
                        </span>
                        <span className="text-text-secondary font-mono">
                          {Math.round(row.throughputEps).toLocaleString()} ev/s,{" "}
                          {isSingle
                            ? `${row.wallMs.toLocaleString()} ms`
                            : `${row.barrierOverheadPct.toFixed(1)}% wait`}
                        </span>
                      </div>
                      <div className="h-2 w-full bg-bg-surface-muted overflow-hidden">
                        <div
                          className={
                            isSingle
                              ? "h-full bg-accent-telemetry"
                              : "h-full bg-border-strong"
                          }
                          style={{ width: `${pct.toFixed(1)}%` }}
                        />
                      </div>
                    </div>
                  );
                })}
              </div>

              <p className="text-xs text-text-secondary">
                Barrier wait dominates: Partition 0 coordination and a gRPC
                barrier on every window.
              </p>
            </div>

            {/* Lookahead sensitivity chart */}
            <div className="flex flex-col gap-3.5">
              <div className="flex flex-col gap-1">
                <h3 className="text-base font-semibold text-text-primary">
                  Throughput by lookahead
                </h3>
                <p className="text-xs text-text-secondary">
                  {tier === "MEDIUM" ? "10M events" : "1M events"}, 4 workers
                </p>
              </div>

              <div className="flex flex-col gap-3.5">
                {activeData.lookaheadRows.map((row) => {
                  const pct = (row.throughputEps / lookaheadMax) * 100;
                  const isPeak = row.label === peakLookahead.label;
                  return (
                    <div key={row.label} className="flex flex-col gap-1.5">
                      <div className="flex justify-between text-xs">
                        <span className="font-mono text-text-primary">
                          {row.latencyUs.toLocaleString()} µs
                        </span>
                        <span className="text-text-secondary font-mono">
                          {Math.round(row.throughputEps).toLocaleString()} ev/s,{" "}
                          {Math.round(row.eventsPerWindow).toLocaleString()} per
                          window
                        </span>
                      </div>
                      <div className="h-2 w-full bg-bg-surface-muted overflow-hidden">
                        <div
                          className={
                            isPeak
                              ? "h-full bg-accent-telemetry"
                              : "h-full bg-border-strong"
                          }
                          style={{ width: `${pct.toFixed(1)}%` }}
                        />
                      </div>
                    </div>
                  );
                })}
              </div>

              <p className="text-xs text-text-secondary">
                The {otherTier.tier === "SMALL" ? "1M" : "10M"} suite peaked at{" "}
                <span className="font-mono text-text-primary">
                  {otherPeak.latencyUs.toLocaleString()} µs
                </span>
                :{" "}
                <span className="font-mono text-text-primary">
                  {Math.round(otherPeak.throughputEps).toLocaleString()} ev/s
                </span>
                .
              </p>
            </div>
          </div>
        </section>
      </main>
    </div>
  );
}
