/**
 * Aggregate hub region and city counts from live Vercel request headers.
 * Stores hourly totals only. Never stores IP addresses, user agents, or visit rows.
 */

const HUB_HOSTS = new Set(["www.skylerkaufman.com"]);

const ASSET_EXT =
  /\.(?:js|css|png|jpe?g|webp|gif|svg|ico|woff2?|ttf|map|txt|xml|json|webmanifest|pdf|mp4|mp3)$/i;

let schemaReady = false;

function hourKey(date = new Date()) {
  return date.toISOString().slice(0, 13);
}

function cleanLabel(value, max = 80) {
  if (!value) return "";
  let text = String(value);
  try {
    text = decodeURIComponent(text);
  } catch {
    // Keep the raw header value when it is not URI-encoded.
  }
  return text.replace(/[\u0000-\u001f\u007f]/g, "").trim().slice(0, max);
}

function tursoHttpUrl(url) {
  return String(url || "").replace(/^libsql:/, "https:").replace(/\/$/, "");
}

function arg(value) {
  if (typeof value === "number") return { type: "integer", value: String(value) };
  return { type: "text", value: String(value) };
}

function requestHost(request) {
  const header = (request.headers.get("host") || "").split(":")[0].trim().toLowerCase();
  if (header) return header;
  return new URL(request.url).hostname.toLowerCase();
}

async function turso(statements) {
  const url = tursoHttpUrl(process.env.TURSO_DATABASE_URL);
  const token = process.env.TURSO_AUTH_TOKEN;
  if (!url || !token) {
    const err = new Error("Region and city store is not configured");
    err.status = 503;
    throw err;
  }
  const res = await fetch(`${url}/v2/pipeline`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      requests: [
        ...statements.map((stmt) => ({ type: "execute", stmt })),
        { type: "close" },
      ],
    }),
  });
  const payload = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error("Region and city store query failed");
    err.status = 502;
    throw err;
  }
  const results = payload.results || [];
  for (const result of results) {
    if (result?.type === "error") {
      const err = new Error("Region and city store query failed");
      err.status = 502;
      throw err;
    }
  }
  return results
    .filter((result) => result?.response?.type === "execute")
    .map((result) => result.response.result);
}

async function ensureSchema() {
  if (schemaReady) return;
  await turso([
    {
      sql: `CREATE TABLE IF NOT EXISTS geo_counts (
        hour TEXT NOT NULL,
        kind TEXT NOT NULL,
        country TEXT NOT NULL,
        label TEXT NOT NULL,
        page_views INTEGER NOT NULL,
        PRIMARY KEY (hour, kind, country, label)
      )`,
    },
  ]);
  schemaReady = true;
}

function isPrefetch(request) {
  const purpose = `${request.headers.get("purpose") || ""} ${request.headers.get("sec-purpose") || ""}`.toLowerCase();
  return purpose.includes("prefetch");
}

function isHubDocumentRequest(request) {
  if (request.method !== "GET" && request.method !== "HEAD") return false;
  if (isPrefetch(request)) return false;
  if (process.env.VERCEL_ENV && process.env.VERCEL_ENV !== "production") return false;
  if (!HUB_HOSTS.has(requestHost(request))) return false;
  const path = new URL(request.url).pathname || "/";
  if (path.startsWith("/visitors/summary")) return false;
  if (path.startsWith("/.well-known/")) return false;
  const last = path.split("/").pop() || "";
  if (last && ASSET_EXT.test(last)) return false;
  return true;
}

export async function recordHubGeo(request) {
  if (!isHubDocumentRequest(request)) return false;
  if (!process.env.TURSO_DATABASE_URL || !process.env.TURSO_AUTH_TOKEN) return false;

  const country = cleanLabel(request.headers.get("x-vercel-ip-country"), 2).toUpperCase();
  const region = cleanLabel(request.headers.get("x-vercel-ip-country-region"), 3).toUpperCase();
  const city = cleanLabel(request.headers.get("x-vercel-ip-city"), 80);
  if (!region && !city) return false;

  const hour = hourKey();
  await ensureSchema();
  const statements = [];
  if (region) {
    statements.push({
      sql: `INSERT INTO geo_counts (hour, kind, country, label, page_views)
            VALUES (?, 'region', ?, ?, 1)
            ON CONFLICT(hour, kind, country, label)
            DO UPDATE SET page_views = page_views + 1`,
      args: [arg(hour), arg(country || "ZZ"), arg(region)],
    });
  }
  if (city) {
    statements.push({
      sql: `INSERT INTO geo_counts (hour, kind, country, label, page_views)
            VALUES (?, 'city', ?, ?, 1)
            ON CONFLICT(hour, kind, country, label)
            DO UPDATE SET page_views = page_views + 1`,
      args: [arg(hour), arg(country || "ZZ"), arg(city)],
    });
  }
  await turso(statements);
  return true;
}

function cell(row, index) {
  const value = row?.[index];
  if (value && typeof value === "object" && "value" in value) return value.value;
  return value;
}

export async function readGeoCounts(since = new Date(Date.now() - 12 * 60 * 60 * 1000)) {
  if (!process.env.TURSO_DATABASE_URL || !process.env.TURSO_AUTH_TOKEN) {
    return { available: false, regions: [], cities: [], pageViews: 0 };
  }
  await ensureSchema();
  const cutoff = hourKey(new Date(Date.now() - 48 * 60 * 60 * 1000));
  const results = await turso([
    {
      sql: `DELETE FROM geo_counts WHERE hour < ?`,
      args: [arg(cutoff)],
    },
    {
      sql: `SELECT kind, country, label, SUM(page_views)
            FROM geo_counts
            WHERE hour >= ?
            GROUP BY kind, country, label
            ORDER BY SUM(page_views) DESC, label ASC`,
      args: [arg(hourKey(since))],
    },
  ]);
  const rows = results[1]?.rows || [];
  const regions = [];
  const cities = [];
  let pageViews = 0;
  for (const row of rows) {
    const kind = cell(row, 0);
    const country = cell(row, 1);
    const label = cell(row, 2);
    const count = Number(cell(row, 3) || 0);
    if (kind === "region") {
      regions.push({ country, region: label, pageViews: count });
      pageViews += count;
    } else if (kind === "city") {
      cities.push({ country, city: label, pageViews: count });
    }
  }
  return {
    available: true,
    regions: regions.slice(0, 40),
    cities: cities.slice(0, 40),
    pageViews,
  };
}
