(() => {
  const statusEl = document.getElementById("visitors-status");
  const root = document.getElementById("visitors-root");
  if (!statusEl || !root) return;

  const countryName = (() => {
    try {
      return new Intl.DisplayNames(["en"], { type: "region" });
    } catch {
      return null;
    }
  })();

  function labelCountry(code) {
    if (!code || code === "ZZ") return "Unknown";
    try {
      return countryName?.of(code) || code;
    } catch {
      return code;
    }
  }

  function fmt(n) {
    return new Intl.NumberFormat("en-US").format(n || 0);
  }

  function hourLabel(iso) {
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return date.toLocaleString(undefined, {
      month: "short",
      day: "numeric",
      hour: "numeric",
    });
  }

  function table(headers, rows) {
    const thead = `<tr>${headers
      .map(
        (h) =>
          `<th${h.num ? ' class="num"' : ""}>${escapeHtml(h.label)}</th>`,
      )
      .join("")}</tr>`;
    const body = rows
      .map(
        (cells) =>
          `<tr>${cells
            .map(
              (cell, i) =>
                `<td${headers[i].num ? ' class="num"' : ""}>${cell}</td>`,
            )
            .join("")}</tr>`,
      )
      .join("");
    return `<table class="visitors-table"><thead>${thead}</thead><tbody>${body}</tbody></table>`;
  }

  function escapeHtml(value) {
    return String(value)
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;");
  }

  function chart(series) {
    const rows = series || [];
    if (!rows.length) {
      return `<p class="visitors-note">No hourly totals in this window.</p>`;
    }
    const width = 640;
    const height = 220;
    const pad = { top: 16, right: 12, bottom: 42, left: 36 };
    const innerW = width - pad.left - pad.right;
    const innerH = height - pad.top - pad.bottom;
    const max = Math.max(1, ...rows.map((row) => row.pageViews || 0));
    const gap = 4;
    const barW = Math.max(6, innerW / rows.length - gap);
    const bars = rows
      .map((row, i) => {
        const x = pad.left + i * (innerW / rows.length) + gap / 2;
        const other = row.otherPageViews || 0;
        const bots = row.likelyBotPageViews || 0;
        const otherH = (other / max) * innerH;
        const botH = (bots / max) * innerH;
        const otherY = pad.top + innerH - otherH;
        const botY = otherY - botH;
        const label = hourLabel(row.start);
        return `
          <g>
            <rect class="visitors-chart__other" x="${x.toFixed(1)}" y="${otherY.toFixed(1)}" width="${barW.toFixed(1)}" height="${Math.max(otherH, 0).toFixed(1)}">
              <title>${escapeHtml(label)} · other ${fmt(other)}</title>
            </rect>
            <rect class="visitors-chart__bot" x="${x.toFixed(1)}" y="${botY.toFixed(1)}" width="${barW.toFixed(1)}" height="${Math.max(botH, 0).toFixed(1)}">
              <title>${escapeHtml(label)} · likely bots ${fmt(bots)}</title>
            </rect>
          </g>`;
      })
      .join("");
    const ticks = [0, Math.round(max / 2), max]
      .map((value) => {
        const y = pad.top + innerH - (value / max) * innerH;
        return `<text class="visitors-chart__tick" x="${pad.left - 6}" y="${(y + 3).toFixed(1)}" text-anchor="end">${fmt(value)}</text>
          <line class="visitors-chart__grid" x1="${pad.left}" x2="${width - pad.right}" y1="${y.toFixed(1)}" y2="${y.toFixed(1)}"></line>`;
      })
      .join("");
    const labels = rows
      .map((row, i) => {
        if (i !== 0 && i !== rows.length - 1 && i !== Math.floor(rows.length / 2)) {
          return "";
        }
        const x = pad.left + i * (innerW / rows.length) + barW / 2;
        return `<text class="visitors-chart__label" x="${x.toFixed(1)}" y="${height - 14}" text-anchor="middle">${escapeHtml(hourLabel(row.start))}</text>`;
      })
      .join("");
    return `
      <svg class="visitors-chart" viewBox="0 0 ${width} ${height}" role="img" aria-label="Hourly page views over the last 12 hours, split into likely bots and other traffic">
        ${ticks}
        ${bars}
        ${labels}
      </svg>
      <p class="visitors-legend">
        <span><i class="visitors-swatch visitors-swatch--other"></i> Other page views</span>
        <span><i class="visitors-swatch visitors-swatch--bot"></i> Likely bot page views</span>
      </p>`;
  }

  function render(data) {
    const windowLabel = data.window?.label || "Recent window";
    statusEl.textContent = `${windowLabel} · updated ${new Date(
      data.generatedAt,
    ).toLocaleString()}`;

    const siteRows = (data.sites || []).map((site) => [
      escapeHtml(site.name),
      fmt(site.pageViews),
      fmt(site.requests),
    ]);
    const countryRows = (data.countries || []).map((row) => [
      escapeHtml(labelCountry(row.code)),
      fmt(row.pageViews),
    ]);
    const rejected = data.rejected || {};
    const rejectedCountryRows = (rejected.countries || []).map((row) => [
      escapeHtml(labelCountry(row.code)),
      fmt(row.attempts),
    ]);
    const rejectedSeriesRows = (rejected.series || []).map((row) => [
      escapeHtml(hourLabel(row.start)),
      fmt(row.attempts),
    ]);
    const regionRows = (data.regions || []).map((row) => [
      escapeHtml(
        [labelCountry(row.country), row.region].filter(Boolean).join(" · "),
      ),
      fmt(row.pageViews),
    ]);
    const cityRows = (data.cities || []).map((row) => [
      escapeHtml(
        [row.city, labelCountry(row.country)].filter(Boolean).join(", "),
      ),
      fmt(row.pageViews),
    ]);
    const pathRows = (data.paths || []).map((row) => [
      escapeHtml(row.path),
      fmt(row.pageViews),
    ]);
    const botRows = (data.bots?.categories || []).map((row) => [
      escapeHtml(row.category),
      fmt(row.pageViews),
      fmt(row.requests),
    ]);
    const seriesRows = (data.series || []).map((row) => [
      escapeHtml(hourLabel(row.start)),
      fmt(row.pageViews),
      fmt(row.otherPageViews),
      fmt(row.likelyBotPageViews),
    ]);
    const notes = (data.availability?.notes || [])
      .map((note) => `<li>${escapeHtml(note)}</li>`)
      .join("");

    root.innerHTML = `
      <section class="visitors-kpis" aria-label="Totals">
        <div class="visitors-kpi">
          <span class="visitors-kpi__value">${fmt(data.totals?.pageViews)}</span>
          <span class="visitors-kpi__label">Page views</span>
        </div>
        <div class="visitors-kpi">
          <span class="visitors-kpi__value">${fmt(data.totals?.requests)}</span>
          <span class="visitors-kpi__label">Requests</span>
        </div>
        <div class="visitors-kpi">
          <span class="visitors-kpi__value">${fmt(data.totals?.countries)}</span>
          <span class="visitors-kpi__label">Countries</span>
        </div>
      </section>
      <section class="visitors-section">
        <h2>Page views over time</h2>
        <p class="visitors-note">Hourly page-view totals for the retained 12-hour window. Each bar is an aggregate count, not an individual visit.</p>
        ${chart(data.series)}
        ${
          seriesRows.length
            ? table(
                [
                  { label: "Hour" },
                  { label: "Page views", num: true },
                  { label: "Other", num: true },
                  { label: "Likely bots", num: true },
                ],
                seriesRows,
              )
            : ""
        }
      </section>
      <section class="visitors-section">
        <h2>Sites</h2>
        ${table(
          [
            { label: "Site" },
            { label: "Page views", num: true },
            { label: "Requests", num: true },
          ],
          siteRows,
        )}
      </section>
      <section class="visitors-section">
        <h2>Countries</h2>
        <p class="visitors-note">IP-derived country counts for page views across the hub and linked sites.</p>
        ${
          countryRows.length
            ? table(
                [{ label: "Country" }, { label: "Page views", num: true }],
                countryRows,
              )
            : `<p class="visitors-note">No country counts in this window.</p>`
        }
      </section>
      <section class="visitors-section">
        <h2>Rejected non-US attempts</h2>
        <p class="visitors-note">Firewall denies for non-US public visits. These are blocked requests, not page views. Counts only — no IP addresses, user agents, visit rows, or rule ids.</p>
        <div class="visitors-kpis visitors-kpis--two" aria-label="Rejected totals">
          <div class="visitors-kpi">
            <span class="visitors-kpi__value">${fmt(rejected.total)}</span>
            <span class="visitors-kpi__label">Rejected attempts</span>
          </div>
          <div class="visitors-kpi">
            <span class="visitors-kpi__value">${fmt(rejected.countriesCount)}</span>
            <span class="visitors-kpi__label">Rejected countries</span>
          </div>
        </div>
        <h3 class="visitors-subhead">Countries</h3>
        ${
          rejectedCountryRows.length
            ? table(
                [{ label: "Country" }, { label: "Rejected attempts", num: true }],
                rejectedCountryRows,
              )
            : `<p class="visitors-note">No rejected non-US attempts in this window.</p>`
        }
        <h3 class="visitors-subhead">Hourly totals</h3>
        ${
          rejectedSeriesRows.length
            ? table(
                [
                  { label: "Hour" },
                  { label: "Rejected attempts", num: true },
                ],
                rejectedSeriesRows,
              )
            : `<p class="visitors-note">No hourly rejected totals in this window.</p>`
        }
      </section>
      <section class="visitors-section">
        <h2>Regions and cities</h2>
        <p class="visitors-note">New hub visits are counted from live request headers. Only region and city totals are kept. Earlier visits and linked sites stay country-only.</p>
        <h3 class="visitors-subhead">Regions</h3>
        ${
          regionRows.length
            ? table(
                [{ label: "Region" }, { label: "Page views", num: true }],
                regionRows,
              )
            : `<p class="visitors-note">No region counts recorded yet in this window.</p>`
        }
        <h3 class="visitors-subhead">Cities</h3>
        ${
          cityRows.length
            ? table(
                [{ label: "City" }, { label: "Page views", num: true }],
                cityRows,
              )
            : `<p class="visitors-note">No city counts recorded yet in this window.</p>`
        }
      </section>
      <section class="visitors-section">
        <h2>Likely bots</h2>
        <p class="visitors-note">Likely bots are inferred from the user agent already stored with each request. Counts only — raw user agents are not shown.</p>
        <div class="visitors-kpis visitors-kpis--two" aria-label="Bot split">
          <div class="visitors-kpi">
            <span class="visitors-kpi__value">${fmt(data.bots?.likelyBotPageViews)}</span>
            <span class="visitors-kpi__label">Likely bot page views</span>
          </div>
          <div class="visitors-kpi">
            <span class="visitors-kpi__value">${fmt(data.bots?.otherPageViews)}</span>
            <span class="visitors-kpi__label">Other page views</span>
          </div>
        </div>
        <p class="visitors-note">Requests: ${fmt(data.bots?.likelyBotRequests)} likely bot, ${fmt(data.bots?.otherRequests)} other.</p>
        ${
          botRows.length
            ? table(
                [
                  { label: "Category" },
                  { label: "Page views", num: true },
                  { label: "Requests", num: true },
                ],
                botRows,
              )
            : `<p class="visitors-note">No likely bot categories in this window.</p>`
        }
      </section>
      <section class="visitors-section">
        <h2>Pages</h2>
        ${
          pathRows.length
            ? table(
                [{ label: "Page" }, { label: "Page views", num: true }],
                pathRows,
              )
            : `<p class="visitors-note">No page views in this window.</p>`
        }
      </section>
      <section class="visitors-section">
        <h2>Referrers</h2>
        <p class="visitors-note">Referrer totals were not available from the host request logs on this plan.</p>
      </section>
      <section class="visitors-section">
        <h2>What this page uses</h2>
        <ul class="visitors-notes">${notes}</ul>
      </section>
    `;
    root.hidden = false;
  }

  fetch("/visitors/summary", { headers: { accept: "application/json" } })
    .then(async (res) => {
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(data.detail || data.error || `HTTP ${res.status}`);
      }
      render(data);
    })
    .catch((err) => {
      statusEl.textContent = `Could not load traffic totals. ${err.message}`;
    });
})();
