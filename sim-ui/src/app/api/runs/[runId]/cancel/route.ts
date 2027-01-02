import { NextRequest, NextResponse } from "next/server";
import { COORDINATOR_URL } from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export async function POST(
  _req: NextRequest,
  context: { params: Promise<{ runId: string }> }
): Promise<NextResponse> {
  const { runId } = await context.params;
  try {
    const upstream = await fetch(
      `${COORDINATOR_URL}/api/runs/${encodeURIComponent(runId)}/cancel`,
      { method: "POST", signal: AbortSignal.timeout(3000) }
    );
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
