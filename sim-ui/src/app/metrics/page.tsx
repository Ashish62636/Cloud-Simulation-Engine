import { MetricsClient } from "@/components/MetricsClient";
import {
  fetchClusterSnapshot,
  fetchPrometheusText,
} from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export default async function MetricsPage() {
  const [cluster, prom] = await Promise.all([
    fetchClusterSnapshot(),
    fetchPrometheusText(),
  ]);

  return (
    <MetricsClient cluster={cluster} initialRawMetrics={prom.raw} />
  );
}
