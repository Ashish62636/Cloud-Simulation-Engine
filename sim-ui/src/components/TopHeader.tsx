"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

export interface TopHeaderProps {
  connected: boolean;
  workersConnected: number;
  maxWorkerReplicas: number;
}

const NAV_ITEMS = [
  { href: "/", label: "Control plane" },
  { href: "/benchmarks", label: "Benchmarks" },
  { href: "/metrics", label: "Metrics" },
] as const;

export function TopHeader({
  connected,
  workersConnected,
  maxWorkerReplicas,
}: TopHeaderProps) {
  const pathname = usePathname();

  return (
    <header className="border-b border-border-subtle bg-bg-canvas">
      <div className="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 flex flex-wrap items-center gap-4 md:gap-8">
        <Link
          href="/"
          className="py-4 text-base font-semibold text-text-primary tracking-tight whitespace-nowrap"
        >
          Cloud Simulation Engine
        </Link>

        <nav aria-label="Primary" className="flex items-center gap-6">
          {NAV_ITEMS.map((item) => {
            const active =
              item.href === "/"
                ? pathname === "/"
                : pathname.startsWith(item.href);
            return (
              <Link
                key={item.href}
                href={item.href}
                className={`py-4 text-sm font-medium border-b-2 transition-colors whitespace-nowrap ${
                  active
                    ? "text-text-primary border-accent-telemetry"
                    : "text-text-secondary border-transparent hover:text-text-primary"
                }`}
              >
                {item.label}
              </Link>
            );
          })}
        </nav>

        <div className="ml-auto hidden lg:flex items-center gap-2 text-xs text-text-secondary">
          <span
            className={`inline-block w-2 h-2 rounded-full ${
              connected ? "bg-status-success" : "bg-status-warning"
            }`}
            aria-hidden="true"
          />
          <span>
            Coordinator{" "}
            <span className="font-mono text-text-primary">:9090</span>,{" "}
            {connected
              ? `${workersConnected}/${maxWorkerReplicas} workers online`
              : "standby mode"}
          </span>
        </div>
      </div>
    </header>
  );
}
