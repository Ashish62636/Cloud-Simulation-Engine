import { NextResponse } from "next/server";
import { fetchPrometheusText } from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export async function GET(): Promise<NextResponse> {
  const data = await fetchPrometheusText();
  return NextResponse.json(data);
}
