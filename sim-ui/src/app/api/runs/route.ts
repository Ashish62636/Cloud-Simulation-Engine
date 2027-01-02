import { NextRequest, NextResponse } from "next/server";
import { COORDINATOR_URL, fetchRunsList } from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export async function GET(): Promise<NextResponse> {
  const runs = await fetchRunsList();
  return NextResponse.json({ runs });
}

export async function POST(req: NextRequest): Promise<NextResponse> {
  try {
    const body = await req.text();
    const upstream = await fetch(`${COORDINATOR_URL}/api/runs`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body,
      signal: AbortSignal.timeout(5000),
    });
    const text = await upstream.text();
    return new NextResponse(text, {
      status: upstream.status,
      headers: { "Content-Type": "application/json" },
    });
  } catch {
    return NextResponse.json(
      { error: `Coordinator unreachable at ${COORDINATOR_URL}` },
      { status: 503 }
    );
  }
}
