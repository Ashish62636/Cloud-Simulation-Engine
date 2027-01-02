import { ControlPlaneClient } from "@/components/ControlPlaneClient";
import { fetchClusterSnapshot, fetchRunsList } from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export default async function ControlPlanePage() {
  const [cluster, runs] = await Promise.all([
    fetchClusterSnapshot(),
    fetchRunsList(),
  ]);

  return <ControlPlaneClient initialCluster={cluster} initialRuns={runs} />;
}
