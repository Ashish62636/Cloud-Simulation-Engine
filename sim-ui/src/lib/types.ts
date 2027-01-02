export type RunStatusType =
  | "PENDING"
  | "RUNNING"
  | "RECOVERING"
  | "COMPLETED"
  | "FAILED"
  | "REJECTED";

export type VmAllocationPolicy = "FIRST_FIT" | "BEST_FIT";
export type CloudletScheduler = "FIRST_FIT" | "ROUND_ROBIN";

export interface WorkerSlotView {
  podId: string;
  state: "RUNNING" | "RECOVERING" | "IDLE" | "FAILED";
  runId: string;
  partitionId: number;
  role: string;
  deletionCost: number;
  lastHeartbeatMs: number;
}

export interface ClusterSnapshot {
  connected: boolean;
  maxWorkerReplicas: number;
  workersConnected: number;
  workersIdle: number;
  workersBusy: number;
  workersDemand: number;
  pendingRuns: number;
  recoveringRuns: number;
  completedRunsTotal: number;
  failedRunsTotal: number;
  rejectedRunsTotal: number;
  recoveryAttemptsTotal: number;
  windowsCompletedTotal: number;
  eventsPerWindowAvg: number;
  workers: WorkerSlotView[];
}

export interface RunRecord {
  runId: string;
  status: RunStatusType;
  workers: number;
  seed: number;
  hostCount: number;
  vmCount: number;
  cloudletCount: number;
  latencyUs: number;
  checkpointIntervalWindows: number;
  maxRecoveryAttempts: number;
  vmPolicy: VmAllocationPolicy;
  cloudletScheduler: CloudletScheduler;
  recoveryAttempts: number;
  updatedAtEpochMs: number;
  error?: string;
  windowId?: number;
  tSimUs?: number;
  checkpointsCommitted?: number;
  lastCheckpointWindowId?: number;
  lastBarrierWaitMs?: number;
  liveThroughputEps?: number;
  makespanUs?: number;
  totalEventsProcessed?: number;
  placedVms?: number;
  rejectedVms?: number;
  completedCloudlets?: number;
  signature?: string;
}

export interface RunProgressEvent {
  runId: string;
  status: RunStatusType;
  attemptId: number;
  recoveryAttempts: number;
  windowId: number;
  tSimUs: number;
  eventsInWindow: number;
  eventsProcessed: number;
  checkpointsCommitted: number;
  lastCheckpointWindowId: number;
  lastBarrierWaitMs: number;
  throughputEps: number;
  timestampMs: number;
  signature?: string;
  error?: string;
}

export interface RunSubmissionPayload {
  runId: string;
  workers: number;
  seed: number;
  hostCount: number;
  vmCount: number;
  cloudletCount: number;
  latencyUs: number;
  checkpointIntervalWindows: number;
  maxRecoveryAttempts: number;
  vmPolicy: VmAllocationPolicy;
  cloudletScheduler: CloudletScheduler;
}

export interface BenchmarkRow {
  label: string;
  tier: "SMALL" | "MEDIUM";
  mode: string;
  workers: number;
  latencyUs: number;
  wallMs: number;
  eventsProcessed: number;
  windowsCompleted: number;
  eventsPerWindow: number;
  barrierWaitMs: number;
  barrierOverheadPct: number;
  throughputEps: number;
  speedupVsSingle: number;
  parallelEfficiency: number;
  matchesSingleNode: boolean;
  signature: string;
}

export interface BenchmarkTierData {
  tier: "SMALL" | "MEDIUM";
  cloudlets: number;
  sourcePath: string;
  scalingRows: BenchmarkRow[];
  lookaheadRows: BenchmarkRow[];
}
