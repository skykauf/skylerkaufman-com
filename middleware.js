import { buildTrafficSummary, TEAM_ID } from "./lib/traffic-summary.js";
import { readGeoCounts, recordHubGeo } from "./lib/geo-counts.js";

export const config = {
  matcher: ["/((?!.*\\..*).*)"],
};

let cache = { expires: 0, body: null };

export default async function middleware(request, context) {
  const url = new URL(request.url);
  if (url.pathname === "/visitors/summary") {
    return summaryResponse(request);
  }

  const task = recordHubGeo(request).catch(() => {});
  if (typeof context?.waitUntil === "function") {
    context.waitUntil(task);
    return;
  }
  await task;
}

async function summaryResponse(request) {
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
    try {
      const geo = await readGeoCounts(new Date(summary.window.start));
      summary.regions = geo.regions;
      summary.cities = geo.cities;
      summary.locations.region = geo.available;
      summary.locations.city = geo.available;
      summary.availability.region = geo.available;
      summary.availability.city = geo.available;
      summary.availability.headerGeo = geo.available;
      summary.totals.regions = geo.regions.length;
      summary.totals.cities = geo.cities.length;
      summary.totals.headerGeoPageViews = geo.pageViews;
      if (geo.available) {
        summary.availability.notes = summary.availability.notes.map((note) =>
          note.startsWith("Region and city are not present")
            ? "Region and city counts for new hub visits come from live request headers and are stored as hourly aggregates only. Earlier visits and linked sites stay country-only because retained request logs do not keep region or city."
            : note,
        );
      }
    } catch {
      summary.availability.notes = [
        ...summary.availability.notes,
        "Region and city header counts could not be read for this window.",
      ];
    }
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
