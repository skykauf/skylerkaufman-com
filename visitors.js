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
    const pathRows = (data.paths || []).map((row) => [
      escapeHtml(row.path),
      fmt(row.pageViews),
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
        <p class="visitors-note">IP-derived country counts for page views. Region and city were not available in the retained host logs.</p>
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
