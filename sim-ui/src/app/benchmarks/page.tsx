import { BenchmarksClient } from "@/components/BenchmarksClient";
import { loadArchivedBenchmarks } from "@/lib/benchmarks";
import { fetchClusterSnapshot } from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export default async function BenchmarksPage() {
  const [cluster, benchmarks] = await Promise.all([
    fetchClusterSnapshot(),
    loadArchivedBenchmarks(),
  ]);

  return (
    <BenchmarksClient
      cluster={cluster}
      small={benchmarks.small}
      medium={benchmarks.medium}
    />
  );
}
