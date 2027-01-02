import { NextResponse } from "next/server";
import { fetchClusterSnapshot } from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export async function GET(): Promise<NextResponse> {
  const cluster = await fetchClusterSnapshot();
  return NextResponse.json(cluster);
}
