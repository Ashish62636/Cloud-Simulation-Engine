import type { ClusterSnapshot, RunRecord } from "./types";

export const COORDINATOR_URL =
  process.env.COORDINATOR_URL?.replace(/\/$/, "") ?? "http://127.0.0.1:8080";

const DISCONNECTED_CLUSTER: ClusterSnapshot = {
  connected: false,
  maxWorkerReplicas: 8,
  workersConnected: 0,
  workersIdle: 0,
  workersBusy: 0,
  workersDemand: 0,
  pendingRuns: 0,
  recoveringRuns: 0,
  completedRunsTotal: 0,
  failedRunsTotal: 0,
  rejectedRunsTotal: 0,
  recoveryAttemptsTotal: 0,
  windowsCompletedTotal: 0,
  eventsPerWindowAvg: 0,
  workers: [],
};

export async function fetchClusterSnapshot(): Promise<ClusterSnapshot> {
  try {
    const res = await fetch(`${COORDINATOR_URL}/api/cluster`, {
      cache: "no-store",
      signal: AbortSignal.timeout(2500),
    });
    if (!res.ok) {
      return DISCONNECTED_CLUSTER;
    }
    const data = (await res.json()) as Omit<ClusterSnapshot, "connected">;
    return { ...data, connected: true };
  } catch {
    return DISCONNECTED_CLUSTER;
  }
}

export async function fetchRunsList(): Promise<RunRecord[]> {
  try {
    const res = await fetch(`${COORDINATOR_URL}/api/runs`, {
      cache: "no-store",
      signal: AbortSignal.timeout(2500),
    });
    if (!res.ok) {
      return [];
    }
    const data = (await res.json()) as { runs?: RunRecord[] };
    return data.runs ?? [];
  } catch {
    return [];
  }
}

export async function fetchPrometheusText(): Promise<{
  connected: boolean;
  raw: string;
}> {
  try {
    const res = await fetch(`${COORDINATOR_URL}/metrics`, {
      cache: "no-store",
      signal: AbortSignal.timeout(2500),
    });
    if (!res.ok) {
      return { connected: false, raw: "" };
    }
    return { connected: true, raw: await res.text() };
  } catch {
    return { connected: false, raw: "" };
  }
}
