/**
 * Aggregate site traffic from Vercel CDN request records.
 * Returns counts only. Never includes IP addresses, user agents, or visit rows.
 */

export const TEAM_ID = "team_rv6JTUQsD5giK3M5YJsZTQUD";

export const SITES = [
  {
    id: "hub",
    name: "Hub",
    host: "skylerkaufman.com",
    projectId: "prj_Y9wO2QKFystthnR1Z83Zewb5TJJA",
    hosts: ["skylerkaufman.com", "www.skylerkaufman.com"],
  },
  {
    id: "health",
    name: "Health",
    host: "health.skylerkaufman.com",
    projectId: "prj_6ttLEn38Ei6CKJI1yXagd6cC6p1R",
    hosts: ["health.skylerkaufman.com"],
  },
  {
    id: "travel",
    name: "Travel",
    host: "travel.skylerkaufman.com",
    projectId: "prj_i0VFAEWdxVZQwYLfYXbmN9tm6K1d",
    hosts: ["travel.skylerkaufman.com"],
  },
  {
    id: "books",
    name: "Books",
    host: "books.skylerkaufman.com",
    projectId: "prj_amahryE5EqciqlqKpG95EqCAbqTE",
    hosts: ["books.skylerkaufman.com"],
  },
  {
    id: "volleyball",
    name: "Volleyball",
    host: "volleyball.skylerkaufman.com",
    projectId: "prj_qM7xyhVIFn9qQ6JH5LmwVpNpyOpd",
    hosts: ["volleyball.skylerkaufman.com"],
  },
  {
    id: "career",
    name: "Career",
    host: "career.skylerkaufman.com",
    projectId: "prj_BOhojLYWSZllYQlSwvLnOBmI7fip",
    hosts: ["career.skylerkaufman.com"],
  },
  {
    id: "education",
    name: "Education",
    host: "education.skylerkaufman.com",
    projectId: "prj_9K0VEOwcRmD1yM9KNv4vCYYKdpw8",
    hosts: ["education.skylerkaufman.com"],
  },
  {
    id: "writing",
    name: "Writing",
    host: "writing.skylerkaufman.com",
    projectId: "prj_rjVAQB3vOYUxbEfaGOTgkRXJEOOb",
    hosts: ["writing.skylerkaufman.com"],
  },
  {
    id: "finance",
    name: "Finance",
    host: "finance.skylerkaufman.com",
    projectId: "prj_1oE5InX55EZpBjw4Edielq8ZIZgm",
    hosts: ["finance.skylerkaufman.com"],
  },
  {
    id: "gambling",
    name: "Gambling",
    host: "gambling.skylerkaufman.com",
    projectId: "prj_yW0H520odBCKs37p5XGKMNN2ip6P",
    hosts: ["gambling.skylerkaufman.com"],
  },
];

const SITE_BY_HOST = new Map();
const SITE_BY_PROJECT = new Map();
for (const site of SITES) {
  SITE_BY_PROJECT.set(site.projectId, site);
  for (const host of site.hosts) SITE_BY_HOST.set(host, site);
}

const ASSET_EXT =
  /\.(?:js|css|png|jpe?g|webp|gif|svg|ico|woff2?|ttf|map|txt|xml|json|webmanifest|pdf|mp4|mp3)$/i;

const SELECT_FIELDS = [
  "projectId",
  "requestHostname",
  "requestPath",
  "requestMethod",
  "httpStatus",
  "clientIpCountry",
  "pathType",
];

function isoMs(date) {
  return date.toISOString().replace(/(\.\d{3})\d*Z$/, "$1Z");
}

function isDocumentPath(path) {
  if (!path) return false;
  const clean = path.split("?")[0] || "/";
  if (clean.startsWith("/_next/")) return false;
  if (clean.startsWith("/api/") || clean === "/api") return false;
  if (clean.startsWith("/.well-known/")) return false;
  if (clean.startsWith("/visitors/summary")) return false;
  const last = clean.split("/").pop() || "";
  if (last && ASSET_EXT.test(last)) return false;
  return true;
}

function isPageView(event) {
  const method = event.requestMethod || "";
  const status = Number(event.httpStatus || 0);
  if (method !== "GET" && method !== "HEAD") return false;
  if (status !== 200 && status !== 304) return false;
  const host = (event.requestHostname || "").toLowerCase();
  if (!SITE_BY_HOST.has(host)) return false;
  return isDocumentPath(event.requestPath || "/");
}

function bump(map, key, n = 1) {
  map.set(key, (map.get(key) || 0) + n);
}

function ranked(map, limit = 20) {
  return [...map.entries()]
    .sort((a, b) => b[1] - a[1] || String(a[0]).localeCompare(String(b[0])))
    .slice(0, limit)
    .map(([key, count]) => ({ key, count }));
}

async function fetchEvents(token, teamId, start, end) {
  const events = [];
  let cursor = null;
  for (let page = 0; page < 25; page += 1) {
    const body = {
      event: "vercel.proxy_response",
      scope: {
        ownerId: teamId,
        projectIds: SITES.map((site) => site.projectId),
      },
      timeRange: { start: isoMs(start), end: isoMs(end) },
      select: SELECT_FIELDS,
      order: "desc",
      limit: 1000,
      filter: 'environment:"production" AND NOT pathType:"background_func"',
    };
    if (cursor) body.cursor = cursor;

    const res = await fetch(
      `https://api.vercel.com/v1/observability/events?teamId=${encodeURIComponent(teamId)}`,
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${token}`,
          "Content-Type": "application/json",
          "x-vercel-observability-query-reason": "skylerkaufman-visitors-aggregates",
        },
        body: JSON.stringify(body),
      },
    );
    const payload = await res.json().catch(() => ({}));
    if (!res.ok) {
      const message =
        payload?.error?.message || `Traffic query failed (${res.status})`;
      const err = new Error(message);
      err.status = res.status;
      throw err;
    }
    for (const event of payload.events || []) events.push(event);
    if (!payload.pagination?.hasMore) break;
    cursor = payload.pagination.nextCursor;
    if (!cursor) break;
  }
  return events;
}

export async function buildTrafficSummary({
  token,
  teamId = TEAM_ID,
  now = new Date(),
} = {}) {
  if (!token) {
    const err = new Error("Traffic source is not configured");
    err.status = 503;
    throw err;
  }

  const end = now;
  const start = new Date(end.getTime() - 12 * 60 * 60 * 1000);
  const events = await fetchEvents(token, teamId, start, end);

  const countries = new Map();
  const paths = new Map();
  const sites = new Map(
    SITES.map((site) => [
      site.id,
      { id: site.id, name: site.name, host: site.host, pageViews: 0, requests: 0 },
    ]),
  );

  let requests = 0;
  let pageViews = 0;

  for (const event of events) {
    const host = (event.requestHostname || "").toLowerCase();
    const site = SITE_BY_HOST.get(host) || SITE_BY_PROJECT.get(event.projectId);
    if (!site || !SITE_BY_HOST.has(host)) continue;
    requests += 1;
    const row = sites.get(site.id);
    row.requests += 1;
    if (!isPageView(event)) continue;
    pageViews += 1;
    row.pageViews += 1;
    const country = (event.clientIpCountry || "").toUpperCase() || "ZZ";
    bump(countries, country);
    const path = event.requestPath || "/";
    bump(paths, `${site.name} ${path}`);
  }

  return {
    generatedAt: end.toISOString(),
    window: {
      label: "Last 12 hours",
      start: start.toISOString(),
      end: end.toISOString(),
      hours: 12,
    },
    totals: {
      pageViews,
      requests,
      countries: countries.size,
    },
    sites: [...sites.values()],
    countries: ranked(countries, 40).map((row) => ({
      code: row.key,
      pageViews: row.count,
    })),
    paths: ranked(paths, 20).map((row) => ({
      path: row.key,
      pageViews: row.count,
    })),
    referrers: [],
    locations: {
      country: true,
      region: false,
      city: false,
    },
    availability: {
      webAnalytics: false,
      requestLogs: true,
      referrers: false,
      country: true,
      region: false,
      city: false,
      notes: [
        "Vercel Web Analytics is not enabled on the hub or the linked sites, so there is no analytics history.",
        "Totals come from Vercel CDN request records for the last 12 hours, which is the retention window on this Hobby plan.",
        "Country counts are derived from visitor IP addresses by the host. Raw IP addresses are not stored or shown.",
        "Region and city are not present in the retained request records. The host request headers can supply them at request time, but those values are not kept in the 12-hour log window.",
        "Referrer fields are not returned by the request-log API on this plan. Filtering by referrer requires Observability Plus.",
        "Cloudflare analytics is not a source for this domain.",
      ],
    },
  };
}
