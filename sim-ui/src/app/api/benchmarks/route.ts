import { NextResponse } from "next/server";
import { loadArchivedBenchmarks } from "@/lib/benchmarks";

export async function GET(): Promise<NextResponse> {
  const data = await loadArchivedBenchmarks();
  return NextResponse.json(data);
}
