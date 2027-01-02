export interface WorkerDemandBarProps {
  maxSlots: number;
  busy: number;
  recovering: number;
  pending: number;
  size?: "compact" | "default";
}

export function WorkerDemandBar({
  maxSlots,
  busy,
  recovering,
  pending,
  size = "compact",
}: WorkerDemandBarProps) {
  const safeMax = Math.max(1, Math.min(maxSlots, 16));
  const clampedBusy = Math.min(busy, safeMax);
  const clampedRecovering = Math.min(recovering, safeMax - clampedBusy);
  const clampedPending = Math.min(pending, safeMax - clampedBusy - clampedRecovering);

  const slots = Array.from({ length: safeMax }, (_, idx) => {
    if (idx < clampedBusy) return "busy";
    if (idx < clampedBusy + clampedRecovering) return "recovering";
    if (idx < clampedBusy + clampedRecovering + clampedPending) return "pending";
    return "free";
  });

  const slotDims = size === "compact" ? "w-5 h-3.5" : "w-8 h-5";

  return (
    <div
      role="img"
      aria-label={`${clampedBusy} busy, ${clampedRecovering} recovering, ${clampedPending} pending, ${safeMax - clampedBusy - clampedRecovering - clampedPending} free`}
      className="flex items-center gap-1"
    >
      {slots.map((kind, idx) => {
        if (kind === "busy") {
          return (
            <span
              key={idx}
              className={`${slotDims} bg-accent-telemetry inline-block`}
            />
          );
        }
        if (kind === "recovering") {
          return (
            <span
              key={idx}
              className={`${slotDims} bg-status-warning inline-block`}
            />
          );
        }
        if (kind === "pending") {
          return (
            <span
              key={idx}
              className={`${slotDims} border-2 border-dashed border-accent-telemetry inline-block`}
            />
          );
        }
        return (
          <span
            key={idx}
            className={`${slotDims} bg-bg-surface-muted inline-block`}
          />
        );
      })}
    </div>
  );
}
