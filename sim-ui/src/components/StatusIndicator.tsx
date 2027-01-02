import { Check, X } from "lucide-react";
import type { RunStatusType } from "@/lib/types";

export interface StatusIndicatorProps {
  status: RunStatusType | "IDLE" | "FAILED_WORKER";
  labelOverride?: string;
}

const LABELS: Record<StatusIndicatorProps["status"], string> = {
  PENDING: "Pending",
  RUNNING: "Running",
  RECOVERING: "Recovering",
  COMPLETED: "Completed",
  FAILED: "Failed",
  REJECTED: "Rejected",
  IDLE: "Idle",
  FAILED_WORKER: "Failed",
};

export function StatusIndicator({ status, labelOverride }: StatusIndicatorProps) {
  const label = labelOverride ?? LABELS[status] ?? status;

  return (
    <span className="inline-flex items-center gap-2 text-sm text-text-primary whitespace-nowrap">
      <span
        aria-hidden="true"
        className="inline-flex items-center justify-center w-3.5 h-3.5 shrink-0"
      >
        {status === "PENDING" || status === "IDLE" ? (
          <svg viewBox="0 0 12 12" className="w-2.5 h-2.5">
            <circle
              cx="6"
              cy="6"
              r="4.5"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              className="text-text-secondary"
            />
          </svg>
        ) : status === "RUNNING" ? (
          <svg viewBox="0 0 12 12" className="w-2.5 h-2.5">
            <circle cx="6" cy="6" r="5" className="fill-accent-telemetry" />
          </svg>
        ) : status === "RECOVERING" ? (
          <svg viewBox="0 0 12 12" className="w-3 h-2.5">
            <polygon points="6,1 11,11 1,11" className="fill-status-warning" />
          </svg>
        ) : status === "COMPLETED" ? (
          <Check className="w-3.5 h-3.5 text-status-success" strokeWidth={2.25} />
        ) : status === "FAILED" || status === "FAILED_WORKER" ? (
          <svg viewBox="0 0 12 12" className="w-2.5 h-2.5">
            <rect x="1.5" y="1.5" width="9" height="9" className="fill-status-danger" />
          </svg>
        ) : (
          <X className="w-3.5 h-3.5 text-text-secondary" strokeWidth={2} />
        )}
      </span>
      <span>{label}</span>
    </span>
  );
}
