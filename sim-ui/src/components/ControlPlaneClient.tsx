"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import { TopHeader } from "./TopHeader";
import { StatusIndicator } from "./StatusIndicator";
import { WorkerDemandBar } from "./WorkerDemandBar";
import type {
  CloudletScheduler,
  ClusterSnapshot,
  RunProgressEvent,
  RunRecord,
  RunSubmissionPayload,
  VmAllocationPolicy,
} from "@/lib/types";

export interface ControlPlaneClientProps {
  initialCluster: ClusterSnapshot;
  initialRuns: RunRecord[];
}

function defaultFormState(): RunSubmissionPayload {
  return {
    runId: `run-${Math.floor(1000 + Math.random() * 9000)}`,
    workers: 2,
    seed: 9001,
    hostCount: 4,
    vmCount: 8,
    cloudletCount: 400,
    latencyUs: 5000,
    checkpointIntervalWindows: 5,
    maxRecoveryAttempts: 3,
    vmPolicy: "BEST_FIT",
    cloudletScheduler: "ROUND_ROBIN",
  };
}

function formatSignaturePrefix(signature?: string): string {
  if (!signature) return "";
  const parts = signature.split(":");
  if (parts.length < 2) return signature;
  return `${Number(parts[0]).toLocaleString()} ev · xor ${parts[1].slice(0, 10)}`;
}

export function ControlPlaneClient({
  initialCluster,
  initialRuns,
}: ControlPlaneClientProps) {
  const [cluster, setCluster] = useState<ClusterSnapshot>(initialCluster);
  const [runs, setRuns] = useState<RunRecord[]>(initialRuns);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(
    initialRuns[0]?.runId ?? null
  );
  const [liveProgress, setLiveProgress] = useState<RunProgressEvent | null>(null);

  const [form, setForm] = useState<RunSubmissionPayload>(defaultFormState);
  const [submitting, setSubmitting] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [feedback, setFeedback] = useState<{
    kind: "error" | "info";
    text: string;
  } | null>(null);

  const refreshState = useCallback(async () => {
    try {
      const [clusterRes, runsRes] = await Promise.all([
        fetch("/api/cluster", { cache: "no-store" }),
        fetch("/api/runs", { cache: "no-store" }),
      ]);
      if (clusterRes.ok) {
        const nextCluster = (await clusterRes.json()) as ClusterSnapshot;
        setCluster(nextCluster);
      }
      if (runsRes.ok) {
        const data = (await runsRes.json()) as { runs?: RunRecord[] };
        if (Array.isArray(data.runs)) {
          setRuns(data.runs);
          setSelectedRunId((prev) => prev ?? data.runs?.[0]?.runId ?? null);
        }
      }
    } catch {
      // Transient polling errors are recovered on next interval
    }
  }, []);

  useEffect(() => {
    const id = setInterval(() => {
      void refreshState();
    }, 2000);
    return () => clearInterval(id);
  }, [refreshState]);

  const leadingRun = useMemo(() => {
    if (selectedRunId) {
      const match = runs.find((r) => r.runId === selectedRunId);
      if (match) return match;
    }
    return (
      runs.find((r) => r.status === "RECOVERING" || r.status === "RUNNING") ??
      runs[0] ??
      null
    );
  }, [runs, selectedRunId]);

  const isStreamingRun =
    leadingRun != null &&
    (leadingRun.status === "PENDING" ||
      leadingRun.status === "RUNNING" ||
      leadingRun.status === "RECOVERING");

  useEffect(() => {
    if (!leadingRun || !isStreamingRun) {
      return;
    }
    const es = new EventSource(
      `/api/runs/${encodeURIComponent(leadingRun.runId)}/events`
    );
    const onEvent = (evt: MessageEvent<string>) => {
      try {
        const parsed = JSON.parse(evt.data) as RunProgressEvent;
        setLiveProgress(parsed);
        if (
          parsed.status === "COMPLETED" ||
          parsed.status === "FAILED" ||
          parsed.status === "REJECTED"
        ) {
          es.close();
          void refreshState();
        }
      } catch {
        // Ignore malformed frame
      }
    };
    es.addEventListener("progress", onEvent as EventListener);
    es.addEventListener("complete", onEvent as EventListener);
    es.onerror = () => {
      es.close();
    };
    return () => {
      es.close();
    };
  }, [leadingRun?.runId, isStreamingRun, refreshState]);

  async function handleSubmit(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault();
    setSubmitting(true);
    setFeedback(null);
    try {
      const res = await fetch("/api/runs", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(form),
      });
      const body = (await res.json()) as {
        runId?: string;
        status?: string;
        error?: string;
      };
      if (!res.ok) {
        setFeedback({
          kind: "error",
          text: body.error ?? `Request rejected (${res.status})`,
        });
        await refreshState();
        return;
      }
      const nextRunId = body.runId ?? form.runId;
      setSelectedRunId(nextRunId);
      setLiveProgress(null);
      setFeedback({
        kind: "info",
        text: `Submitted ${nextRunId} (${body.status ?? "PENDING"})`,
      });
      setForm((prev) => ({
        ...prev,
        runId: `run-${Math.floor(1000 + Math.random() * 9000)}`,
      }));
      await refreshState();
    } catch {
      setFeedback({
        kind: "error",
        text: "Failed to reach coordinator API.",
      });
    } finally {
      setSubmitting(false);
    }
  }

  async function handleCancelRun(runId: string) {
    setCancelling(true);
    try {
      await fetch(`/api/runs/${encodeURIComponent(runId)}/cancel`, {
        method: "POST",
      });
      await refreshState();
    } finally {
      setCancelling(false);
    }
  }

  const activeProgress =
    liveProgress && leadingRun && liveProgress.runId === leadingRun.runId
      ? liveProgress
      : null;

  const liveRate =
    activeProgress && activeProgress.throughputEps > 0
      ? `${Math.round(activeProgress.throughputEps).toLocaleString()} ev/s`
      : leadingRun?.liveThroughputEps && leadingRun.liveThroughputEps > 0
        ? `${Math.round(leadingRun.liveThroughputEps).toLocaleString()} ev/s`
        : leadingRun?.makespanUs && leadingRun.totalEventsProcessed
          ? `${Math.round((leadingRun.totalEventsProcessed / Math.max(1, leadingRun.makespanUs)) * 1_000_000).toLocaleString()} ev/s`
          : "0 ev/s";

  const lastCkptLabel =
    activeProgress && activeProgress.lastCheckpointWindowId >= 0
      ? `w${activeProgress.lastCheckpointWindowId}`
      : leadingRun?.lastCheckpointWindowId != null &&
          leadingRun.lastCheckpointWindowId >= 0
        ? `w${leadingRun.lastCheckpointWindowId}`
        : "—";

  const lastCompleted = runs.find((r) => r.status === "COMPLETED");
  const pendingSlots = Math.max(
    0,
    cluster.workersDemand - cluster.workersBusy - cluster.recoveringRuns
  );
  const standbyWorkers = cluster.workers.filter((w) => w.state === "IDLE");
  const scaledToZeroSlots = Math.max(
    0,
    cluster.maxWorkerReplicas - cluster.workersConnected
  );

  return (
    <div className="min-h-screen bg-bg-canvas text-text-primary flex flex-col">
      <TopHeader
        connected={cluster.connected}
        workersConnected={cluster.workersConnected}
        maxWorkerReplicas={cluster.maxWorkerReplicas}
      />

      {/* Plain stat strip matching revised design */}
      <section
        aria-label="Cluster summary"
        className="border-b border-border-subtle"
      >
        <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-5 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-8">
          <div className="flex flex-col gap-1.5">
            <span className="text-xs text-text-secondary">Worker demand</span>
            <span className="text-2xl font-semibold text-text-primary">
              {cluster.workersDemand} of {cluster.maxWorkerReplicas} pods
            </span>
            <WorkerDemandBar
              maxSlots={cluster.maxWorkerReplicas}
              busy={cluster.workersBusy}
              recovering={cluster.recoveringRuns}
              pending={pendingSlots}
              size="compact"
            />
          </div>

          <div className="flex flex-col gap-1.5">
            <span className="text-xs text-text-secondary">
              {isStreamingRun ? "Live barrier rate" : "Observed throughput"}
            </span>
            <span className="text-2xl font-semibold text-text-primary font-mono">
              {liveRate}
            </span>
            <span className="text-xs text-text-secondary">
              {cluster.eventsPerWindowAvg > 0
                ? `${cluster.eventsPerWindowAvg.toFixed(0)} events per window · ${cluster.windowsCompletedTotal.toLocaleString()} windows`
                : "Idle — waiting for active barrier windows"}
            </span>
          </div>

          <div className="flex flex-col gap-1.5">
            <span className="text-xs text-text-secondary">Last checkpoint</span>
            <span className="text-2xl font-semibold font-mono text-text-primary">
              {lastCkptLabel}
            </span>
            <span className="text-xs text-text-secondary">
              Every {leadingRun?.checkpointIntervalWindows ?? form.checkpointIntervalWindows} windows · up to{" "}
              {leadingRun?.maxRecoveryAttempts ?? form.maxRecoveryAttempts} recoveries
            </span>
          </div>

          <div className="flex flex-col gap-1.5">
            <span className="text-xs text-text-secondary">
              Determinism parity
            </span>
            <span className="text-2xl font-semibold text-text-primary">
              {lastCompleted ? "Verified" : "Pending"}
            </span>
            <span className="text-xs text-text-secondary font-mono truncate">
              {lastCompleted?.signature
                ? formatSignaturePrefix(lastCompleted.signature)
                : `${cluster.completedRunsTotal} completed · ${cluster.rejectedRunsTotal} rejected`}
            </span>
          </div>
        </div>
      </section>

      {/* Main Workspace */}
      <main className="max-w-7xl w-full mx-auto px-4 sm:px-6 lg:px-8 py-7 flex flex-col lg:flex-row gap-10 items-start">
        {/* Left column: New run launcher */}
        <section
          aria-labelledby="launcher-heading"
          className="w-full lg:w-80 shrink-0 flex flex-col gap-4"
        >
          <h1
            id="launcher-heading"
            className="text-base font-semibold text-text-primary"
          >
            New run
          </h1>

          <form onSubmit={handleSubmit} className="flex flex-col gap-4">
            <div className="grid grid-cols-2 gap-3">
              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Run ID</span>
                <input
                  name="runId"
                  type="text"
                  required
                  value={form.runId}
                  onChange={(e) =>
                    setForm((p) => ({ ...p, runId: e.target.value }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Workers (1 to {cluster.maxWorkerReplicas})</span>
                <input
                  name="workers"
                  type="number"
                  min={1}
                  max={999}
                  required
                  value={form.workers}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      workers: Number(e.target.value) || 1,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Run seed</span>
                <input
                  name="seed"
                  type="number"
                  value={form.seed}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      seed: Number(e.target.value) || 42,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Lookahead (µs)</span>
                <input
                  name="latencyUs"
                  type="number"
                  min={1}
                  value={form.latencyUs}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      latencyUs: Number(e.target.value) || 1000,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Hosts</span>
                <input
                  name="hostCount"
                  type="number"
                  min={1}
                  value={form.hostCount}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      hostCount: Number(e.target.value) || 4,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>VMs</span>
                <input
                  name="vmCount"
                  type="number"
                  min={1}
                  value={form.vmCount}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      vmCount: Number(e.target.value) || 8,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Cloudlets</span>
                <input
                  name="cloudletCount"
                  type="number"
                  min={1}
                  value={form.cloudletCount}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      cloudletCount: Number(e.target.value) || 100,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Checkpoint every</span>
                <input
                  name="checkpointIntervalWindows"
                  type="number"
                  min={0}
                  value={form.checkpointIntervalWindows}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      checkpointIntervalWindows: Number(e.target.value) || 0,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Max recoveries</span>
                <input
                  name="maxRecoveryAttempts"
                  type="number"
                  min={0}
                  value={form.maxRecoveryAttempts}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      maxRecoveryAttempts: Number(e.target.value) || 0,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2.5 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                />
              </label>

              <label className="flex flex-col gap-1.5 text-xs text-text-primary">
                <span>VM policy</span>
                <select
                  name="vmPolicy"
                  value={form.vmPolicy}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      vmPolicy: e.target.value as VmAllocationPolicy,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                >
                  <option value="BEST_FIT">BEST_FIT</option>
                  <option value="FIRST_FIT">FIRST_FIT</option>
                </select>
              </label>

              <label className="col-span-2 flex flex-col gap-1.5 text-xs text-text-primary">
                <span>Cloudlet scheduler</span>
                <select
                  name="cloudletScheduler"
                  value={form.cloudletScheduler}
                  onChange={(e) =>
                    setForm((p) => ({
                      ...p,
                      cloudletScheduler: e.target.value as CloudletScheduler,
                    }))
                  }
                  className="h-10 w-full bg-bg-canvas border border-border-strong rounded px-2 font-mono text-sm text-text-primary focus:outline-none focus:border-accent-telemetry"
                >
                  <option value="ROUND_ROBIN">ROUND_ROBIN</option>
                  <option value="FIRST_FIT">FIRST_FIT</option>
                </select>
              </label>
            </div>

            {feedback ? (
              <div
                role={feedback.kind === "error" ? "alert" : "status"}
                className={`text-xs px-3 py-2 rounded border ${
                  feedback.kind === "error"
                    ? "border-status-danger-border text-status-danger-text bg-bg-surface"
                    : "border-border-subtle text-text-secondary bg-bg-surface"
                }`}
              >
                {feedback.text}
              </div>
            ) : null}

            <div className="flex flex-wrap gap-3">
              <button
                type="submit"
                disabled={submitting}
                className="h-11 px-4 rounded bg-accent-primary border border-accent-primary text-sm font-medium text-text-on-accent hover:opacity-90 disabled:bg-bg-surface-elevated disabled:border-bg-surface-elevated disabled:text-text-disabled cursor-pointer"
              >
                {submitting ? "Submitting..." : "Launch simulation"}
              </button>
              <button
                type="button"
                onClick={() => {
                  setForm(defaultFormState());
                  setFeedback(null);
                }}
                className="h-11 px-4 rounded bg-transparent border border-border-strong text-sm font-medium text-text-primary hover:border-text-secondary cursor-pointer"
              >
                Reset defaults
              </button>
            </div>
          </form>
        </section>

        {/* Right column: Leading Run -> Workers -> Recent Runs */}
        <div className="flex-1 min-w-0 w-full flex flex-col gap-7">
          {leadingRun ? (
            <section
              aria-label="Selected run telemetry"
              className="flex flex-col gap-3 pb-5 border-b border-border-subtle"
            >
              <div className="flex flex-wrap items-center gap-4">
                <h2 className="text-2xl font-semibold font-mono text-text-primary">
                  {leadingRun.runId}
                </h2>
                <StatusIndicator status={leadingRun.status} />
                {isStreamingRun ? (
                  <button
                    type="button"
                    disabled={cancelling}
                    onClick={() => void handleCancelRun(leadingRun.runId)}
                    className="ml-auto h-9 px-3 rounded border border-status-danger-border text-xs font-medium text-status-danger-text hover:opacity-90 disabled:opacity-50 cursor-pointer"
                  >
                    {cancelling ? "Cancelling..." : "Cancel run"}
                  </button>
                ) : null}
              </div>

              <p className="text-sm text-text-secondary">
                {leadingRun.status === "COMPLETED" && leadingRun.signature ? (
                  <>
                    Completed{" "}
                    <span className="font-mono text-text-primary">
                      {(leadingRun.totalEventsProcessed ?? 0).toLocaleString()}
                    </span>{" "}
                    events in makespan{" "}
                    <span className="font-mono text-text-primary">
                      {(leadingRun.makespanUs ?? 0).toLocaleString()} µs
                    </span>
                    {" · "}VMs {leadingRun.placedVms ?? 0} placed /{" "}
                    {leadingRun.rejectedVms ?? 0} rejected.
                  </>
                ) : leadingRun.status === "REJECTED" || leadingRun.status === "FAILED" ? (
                  <span className="text-status-danger-text">
                    {leadingRun.error ?? "Run terminated"}
                  </span>
                ) : (
                  <>
                    Attempt {(activeProgress?.attemptId ?? leadingRun.recoveryAttempts + 1)} of{" "}
                    {leadingRun.maxRecoveryAttempts + 1}.{" "}
                    {lastCkptLabel !== "—" ? `Last checkpoint ${lastCkptLabel}, ` : ""}
                    window{" "}
                    <span className="font-mono text-text-primary">
                      {activeProgress?.windowId ?? leadingRun.windowId ?? 0}
                    </span>{" "}
                    (sim time{" "}
                    <span className="font-mono text-text-primary">
                      {(
                        (activeProgress?.tSimUs ?? leadingRun.tSimUs ?? 0) /
                        1_000_000
                      ).toFixed(2)}{" "}
                      s
                    </span>
                    ).
                  </>
                )}
              </p>

              <div className="h-2 w-full bg-bg-surface-muted overflow-hidden rounded">
                <div
                  className={`h-full transition-all ${
                    leadingRun.status === "COMPLETED"
                      ? "bg-status-success w-full"
                      : leadingRun.status === "FAILED" || leadingRun.status === "REJECTED"
                        ? "bg-status-danger w-full"
                        : "bg-accent-telemetry w-1/2"
                  }`}
                />
              </div>

              {leadingRun.signature ? (
                <div className="text-xs font-mono text-text-secondary break-all">
                  Signature: {leadingRun.signature}
                </div>
              ) : null}
            </section>
          ) : null}

          {/* Workers Table (Desktop) + Compact List (Mobile) */}
          <section className="flex flex-col gap-3">
            <h2 className="text-base font-semibold text-text-primary">
              Workers
            </h2>
            <div className="sm:hidden flex flex-col divide-y divide-border-subtle border-b border-border-subtle">
              {cluster.workers.length === 0 ? (
                <p className="py-3 text-sm text-text-secondary">
                  No worker pods connected to coordinator.
                </p>
              ) : (
                cluster.workers.map((w) => (
                  <div
                    key={w.podId}
                    className="py-2.5 flex items-start justify-between gap-3"
                  >
                    <div className="flex flex-col gap-0.5 min-w-0">
                      <span className="text-sm text-text-primary">
                        {w.partitionId >= 0 ? `P${w.partitionId} ` : ""}
                        {w.role}
                      </span>
                      <span className="text-xs font-mono text-text-secondary truncate">
                        {w.podId}
                      </span>
                    </div>
                    <StatusIndicator
                      status={w.state}
                      labelOverride={w.state === "IDLE" ? "Standby" : undefined}
                    />
                  </div>
                ))
              )}
            </div>
            <div className="hidden sm:block overflow-x-auto">
              <table className="w-full border-collapse text-sm">
                <thead>
                  <tr className="border-b border-border-subtle text-left text-xs font-medium text-text-secondary">
                    <th className="py-2.5 pr-4 whitespace-nowrap">Partition</th>
                    <th className="py-2.5 pr-4 whitespace-nowrap">Role</th>
                    <th className="py-2.5 pr-4 whitespace-nowrap">Pod</th>
                    <th className="py-2.5 pr-4 whitespace-nowrap">State</th>
                    <th className="py-2.5 text-right whitespace-nowrap">Cost</th>
                  </tr>
                </thead>
                <tbody>
                  {cluster.workers.length === 0 ? (
                    <tr className="border-b border-border-subtle text-text-secondary">
                      <td colSpan={5} className="py-3 text-sm">
                        No worker pods connected to coordinator.
                      </td>
                    </tr>
                  ) : (
                    cluster.workers.map((w) => (
                      <tr
                        key={w.podId}
                        className="border-b border-border-subtle"
                      >
                        <td className="py-2.5 pr-4 font-mono whitespace-nowrap">
                          {w.partitionId >= 0 ? `P${w.partitionId}` : "—"}
                        </td>
                        <td className="py-2.5 pr-4 whitespace-nowrap">
                          {w.role}
                        </td>
                        <td className="py-2.5 pr-4 font-mono text-text-secondary whitespace-nowrap">
                          {w.podId}
                        </td>
                        <td className="py-2.5 pr-4 whitespace-nowrap">
                          <StatusIndicator
                            status={w.state}
                            labelOverride={
                              w.state === "IDLE" ? "Standby" : undefined
                            }
                          />
                        </td>
                        <td className="py-2.5 text-right font-mono whitespace-nowrap">
                          {w.deletionCost}
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
            <p className="text-xs text-text-secondary">
              {standbyWorkers.length} standby pod
              {standbyWorkers.length === 1 ? "" : "s"}, {scaledToZeroSlots} slot
              {scaledToZeroSlots === 1 ? "" : "s"} scaled to zero
            </p>
          </section>

          {/* Recent Runs Table (Desktop) + Compact List (Mobile) */}
          <section className="flex flex-col gap-3">
            <h2 className="text-base font-semibold text-text-primary">
              Recent runs
            </h2>
            <div className="sm:hidden flex flex-col divide-y divide-border-subtle border-b border-border-subtle">
              {runs.length === 0 ? (
                <p className="py-3 text-sm text-text-secondary">
                  No runs submitted yet.
                </p>
              ) : (
                runs.map((r) => (
                  <button
                    key={r.runId}
                    type="button"
                    onClick={() => setSelectedRunId(r.runId)}
                    className="py-2.5 flex items-center justify-between gap-3 text-left cursor-pointer"
                  >
                    <div className="flex flex-col gap-0.5 min-w-0">
                      <span className="text-sm font-mono text-text-primary truncate">
                        {r.runId}
                      </span>
                      <span className="text-xs font-mono text-text-secondary">
                        {r.workers}w · {r.latencyUs.toLocaleString()} µs ·{" "}
                        {(r.totalEventsProcessed ?? 0).toLocaleString()} ev
                      </span>
                    </div>
                    <StatusIndicator status={r.status} />
                  </button>
                ))
              )}
            </div>
            <div className="hidden sm:block overflow-x-auto">
              <table className="w-full border-collapse text-sm">
                <thead>
                  <tr className="border-b border-border-subtle text-left text-xs font-medium text-text-secondary">
                    <th className="py-2.5 pr-4 whitespace-nowrap">Run</th>
                    <th className="py-2.5 pr-4 whitespace-nowrap">Status</th>
                    <th className="py-2.5 pr-4 text-right whitespace-nowrap">
                      Workers
                    </th>
                    <th className="py-2.5 pr-4 text-right whitespace-nowrap">
                      Lookahead
                    </th>
                    <th className="py-2.5 pr-4 text-right whitespace-nowrap">
                      Events
                    </th>
                    <th className="py-2.5 whitespace-nowrap">Result</th>
                  </tr>
                </thead>
                <tbody>
                  {runs.length === 0 ? (
                    <tr className="border-b border-border-subtle text-text-secondary">
                      <td colSpan={6} className="py-3 text-sm">
                        No runs submitted yet. Launch a simulation from the form.
                      </td>
                    </tr>
                  ) : (
                    runs.map((r) => {
                      const activeRow = leadingRun?.runId === r.runId;
                      return (
                        <tr
                          key={r.runId}
                          onClick={() => setSelectedRunId(r.runId)}
                          className={`border-b border-border-subtle cursor-pointer transition-colors ${
                            activeRow
                              ? "bg-bg-surface"
                              : "hover:bg-bg-surface/60"
                          }`}
                        >
                          <td className="py-2.5 pr-4 font-mono whitespace-nowrap">
                            {r.runId}
                          </td>
                          <td className="py-2.5 pr-4 whitespace-nowrap">
                            <StatusIndicator status={r.status} />
                          </td>
                          <td className="py-2.5 pr-4 text-right font-mono whitespace-nowrap">
                            {r.workers}
                          </td>
                          <td className="py-2.5 pr-4 text-right font-mono whitespace-nowrap">
                            {r.latencyUs.toLocaleString()} µs
                          </td>
                          <td className="py-2.5 pr-4 text-right font-mono whitespace-nowrap">
                            {(r.totalEventsProcessed ?? 0).toLocaleString()}
                          </td>
                          <td className="py-2.5 whitespace-nowrap">
                            {r.status === "COMPLETED" && r.signature ? (
                              <span className="font-mono text-xs text-status-success">
                                {r.signature.split(":")[1]?.slice(0, 10) ?? "Pass"}
                              </span>
                            ) : r.status === "REJECTED" || r.status === "FAILED" ? (
                              <span className="text-xs text-text-secondary">
                                {r.error ?? r.status}
                              </span>
                            ) : (
                              <span className="text-xs text-text-secondary">
                                In progress
                              </span>
                            )}
                          </td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </section>
        </div>
      </main>
    </div>
  );
}
