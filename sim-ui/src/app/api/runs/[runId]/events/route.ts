import { NextRequest, NextResponse } from "next/server";
import { COORDINATOR_URL } from "@/lib/coordinator-client";

export const dynamic = "force-dynamic";

export async function GET(
  req: NextRequest,
  context: { params: Promise<{ runId: string }> }
): Promise<Response> {
  const { runId } = await context.params;
  try {
    const upstream = await fetch(
      `${COORDINATOR_URL}/api/runs/${encodeURIComponent(runId)}/events`,
      {
        headers: { Accept: "text/event-stream" },
        cache: "no-store",
        signal: req.signal,
      }
    );
    if (!upstream.ok || !upstream.body) {
      return NextResponse.json(
        { error: "Unable to open run event stream" },
        { status: upstream.status || 502 }
      );
    }
    return new Response(upstream.body, {
      status: 200,
      headers: {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache, no-transform",
        Connection: "keep-alive",
      },
    });
  } catch {
    return NextResponse.json(
      { error: `Coordinator SSE stream unreachable at ${COORDINATOR_URL}` },
      { status: 503 }
    );
  }
}
