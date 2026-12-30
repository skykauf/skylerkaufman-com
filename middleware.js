import { buildTrafficSummary, TEAM_ID } from "./lib/traffic-summary.js";

export const config = {
  matcher: ["/visitors/summary"],
};

let cache = { expires: 0, body: null };

export default async function middleware(request) {
  const url = new URL(request.url);
  if (url.pathname !== "/visitors/summary") {
    return;
  }

  if (request.method !== "GET" && request.method !== "HEAD") {
    return new Response("Method not allowed", { status: 405 });
  }

  const now = Date.now();
  if (cache.body && cache.expires > now) {
    return json(cache.body, 200);
  }

  try {
    const summary = await buildTrafficSummary({
      token: process.env.TRAFFIC_VERCEL_TOKEN,
      teamId: process.env.TRAFFIC_TEAM_ID || TEAM_ID,
    });
    cache = { expires: now + 60_000, body: summary };
    return json(summary, 200);
  } catch (err) {
    const status = err.status && err.status >= 400 ? err.status : 502;
    return json(
      {
        error: "Traffic totals are unavailable right now.",
        detail: err.message || "Unknown error",
      },
      status,
    );
  }
}

function json(body, status) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "public, max-age=30",
    },
  });
}
