let trendChart = null;
let dqChart = null;
let dataMode = "api"; // "api" (local FastAPI) or "static" (Vercel CDN snapshot)
let staticCache = {};

const fmtINR = (val) => {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
  return `₹${Number(val).toLocaleString("en-IN", { maximumFractionDigits: 0 })}`;
};

const fmtPct = (val) => {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "--";
  const n = Number(val);
  return `${n >= 0 ? "+" : ""}${n.toFixed(1)}%`;
};

async function fetchJSON(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`HTTP ${res.status} for ${url}`);
  return res.json();
}

async function detectMode() {
  try {
    const res = await fetch("/api/health");
    if (res.ok) {
      dataMode = "api";
      return;
    }
  } catch (_) {
    // Static host (e.g., Vercel)
  }
  dataMode = "static";
}

async function getStatic(name) {
  if (!staticCache[name]) {
    staticCache[name] = await fetchJSON(`/data/${name}.json`);
  }
  return staticCache[name];
}

function setupTabs() {
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".tab-pane").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      document.getElementById(btn.dataset.tab).classList.add("active");
    });
  });
}

async function loadFilters() {
  const data = dataMode === "api" ? await fetchJSON("/api/filters") : await getStatic("filters");
  const cropSel = document.getElementById("commoditySelect");
  const marketSel = document.getElementById("marketSelect");

  cropSel.innerHTML = "";
  (data.commodities || []).forEach((c) => {
    const opt = document.createElement("option");
    opt.value = c;
    opt.textContent = c;
    if (c === "Onion") opt.selected = true;
    cropSel.appendChild(opt);
  });

  marketSel.innerHTML = "";
  const allOpt = document.createElement("option");
  allOpt.value = "";
  allOpt.textContent = "All Mandis (State Avg)";
  marketSel.appendChild(allOpt);
  (data.markets || []).forEach((m) => {
    const opt = document.createElement("option");
    opt.value = m;
    opt.textContent = m;
    marketSel.appendChild(opt);
  });
}

async function loadOverview() {
  const data = dataMode === "api" ? await fetchJSON("/api/overview") : await getStatic("overview");
  const engineLabel = dataMode === "static" ? `${data.engine} (snapshot)` : data.engine;
  document.getElementById("engineBadge").textContent = `Engine: ${engineLabel}`;
  document.getElementById("dateBadge").textContent = `Latest: ${data.latest_date || "--"}`;
  document.getElementById("kpiSpikes").textContent = data.latest_day_spikes ?? 0;
  document.getElementById("kpiDrops").textContent = data.latest_day_drops ?? 0;
  document.getElementById("kpiNearby").textContent = data.latest_day_better_nearby ?? 0;
  document.getElementById("kpiAvgGain").textContent = `Avg extra gain: ${fmtINR(data.latest_avg_gain_inr)}/qtl`;

  const run = data.latest_run || {};
  document.getElementById("kpiQuarantine").textContent = `${run.quarantined_rows ?? 0} (${run.quarantine_rate_pct ?? 0}%)`;
  document.getElementById("kpiDedup").textContent = `Duplicates dropped: ${run.duplicates_removed ?? 0}`;

  const bench = data.benchmark || {};
  if (bench.bytes_saved_with_projection_pct !== undefined) {
    document.getElementById("kpiSavings").textContent = `${bench.bytes_saved_with_projection_pct}%`;
    document.getElementById("kpiPartitions").textContent =
      `Scanned ${bench.partitions_scanned}/${bench.total_partitions} partitions (7d window)`;
  }

  renderHealthPanel(run, bench);
}

function renderHealthPanel(run, bench) {
  const runList = document.getElementById("runSummaryList");
  const runItems = [
    ["Latest Run ID", run.run_id || "--"],
    ["Raw Rows Processed", (run.raw_rows_processed ?? 0).toLocaleString("en-IN")],
    ["Valid Rows Before Dedup", (run.valid_rows_before_dedup ?? 0).toLocaleString("en-IN")],
    ["Duplicates Removed", (run.duplicates_removed ?? 0).toLocaleString("en-IN")],
    ["Bad Rows Quarantined", `${run.quarantined_rows ?? 0} (${run.quarantine_rate_pct ?? 0}%)`],
    ["Spellings Normalized", (run.spellings_normalized ?? 0).toLocaleString("en-IN")],
    ["Fuzzy Matches Resolved", (run.fuzzy_matches_resolved ?? 0).toLocaleString("en-IN")],
    ["Missing Days Imputed", (run.missing_days_imputed ?? 0).toLocaleString("en-IN")],
    ["Curated Rows Written", (run.curated_rows_written ?? 0).toLocaleString("en-IN")],
    ["Curated Partitions", run.curated_partitions_written ?? 0],
  ];
  runList.innerHTML = runItems.map(([k, v]) => `<dt>${k}</dt><dd>${v}</dd>`).join("");

  const costList = document.getElementById("costSummaryList");
  if (bench && bench.unpartitioned_csv) {
    const costItems = [
      ["Query Window Benchmarked", `Last ${bench.query_window_days} days`],
      ["Partitions Scanned", `${bench.partitions_scanned} / ${bench.total_partitions} (${bench.partition_pruning_pct}% pruned)`],
      ["Unpartitioned CSV Scan", `${bench.unpartitioned_csv.mb} MB`],
      ["Unpartitioned Parquet Scan", `${bench.unpartitioned_parquet.mb} MB`],
      ["Partitioned Parquet (7d)", `${bench.partitioned_parquet_pruned.mb} MB`],
      ["+ 5-Column Projection", `${bench.partitioned_parquet_projected_5cols.mb} MB`],
      ["Data Scan Saved vs CSV", `${bench.bytes_saved_with_projection_pct}%`],
      [
        "Est. Pan-India Cost / 1k Queries",
        `CSV $${bench.unpartitioned_csv.usd_per_1000_queries_pan_india_est} → $${bench.partitioned_parquet_projected_5cols.usd_per_1000_queries_pan_india_est}`,
      ],
    ];
    costList.innerHTML = costItems.map(([k, v]) => `<dt>${k}</dt><dd>${v}</dd>`).join("");
  } else {
    costList.innerHTML = `<dt>Status</dt><dd>Run scripts/run_benchmark.py</dd>`;
  }
}

async function loadTrends() {
  const commodity = document.getElementById("commoditySelect").value || "Onion";
  const market = document.getElementById("marketSelect").value || "";
  const days = Number(document.getElementById("daysSelect").value || "45");

  let data;
  if (dataMode === "api") {
    const qs = new URLSearchParams({ commodity, days: String(days) });
    if (market) qs.set("market", market);
    data = await fetchJSON(`/api/trends?${qs.toString()}`);
  } else {
    const trendsMap = await getStatic("trends");
    const entry = trendsMap[`${commodity}|${market}`] || { commodity, market: market || "State Average", series: [] };
    data = { ...entry, series: entry.series.slice(-days) };
  }

  document.getElementById("trendTitle").textContent = `${data.commodity} — ${data.market}`;

  const labels = data.series.map((s) => s.arrival_date.slice(5));
  const modal = data.series.map((s) => s.modal_price);
  const avg7 = data.series.map((s) => s.rolling_7d_avg);
  const rain = data.series.map((s) => s.rainfall_mm || 0);

  if (typeof Chart === "undefined") return;

  const ctx = document.getElementById("trendChart").getContext("2d");
  if (trendChart) trendChart.destroy();

  trendChart = new Chart(ctx, {
    type: "line",
    data: {
      labels,
      datasets: [
        {
          label: "Modal Price (₹/qtl)",
          data: modal,
          borderColor: "#38bdf8",
          backgroundColor: "rgba(56, 189, 248, 0.14)",
          borderWidth: 2.5,
          tension: 0.25,
          fill: true,
          yAxisID: "y",
        },
        {
          label: "7-Day Rolling Avg",
          data: avg7,
          borderColor: "#facc15",
          borderDash: [5, 5],
          borderWidth: 2,
          pointRadius: 0,
          tension: 0.2,
          yAxisID: "y",
        },
        {
          type: "bar",
          label: "Rainfall (mm)",
          data: rain,
          backgroundColor: "rgba(96, 165, 250, 0.3)",
          yAxisID: "y1",
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: { mode: "index", intersect: false },
      plugins: {
        legend: { labels: { color: "#cbd5e1", font: { size: 12 } } },
      },
      scales: {
        x: { ticks: { color: "#94a3b8" }, grid: { color: "rgba(36,50,72,0.5)" } },
        y: {
          position: "left",
          ticks: { color: "#94a3b8" },
          grid: { color: "rgba(36,50,72,0.5)" },
          title: { display: true, text: "₹ / quintal", color: "#94a3b8" },
        },
        y1: {
          position: "right",
          beginAtZero: true,
          grid: { drawOnChartArea: false },
          ticks: { color: "#60a5fa" },
          title: { display: true, text: "mm", color: "#60a5fa" },
        },
      },
    },
  });
}

async function loadAlerts() {
  const signal = document.getElementById("signalSelect").value;
  let rows;
  if (dataMode === "api") {
    const qs = new URLSearchParams({ days: "7", limit: "40" });
    if (signal !== "ALL") qs.set("signal", signal);
    const data = await fetchJSON(`/api/alerts?${qs.toString()}`);
    rows = data.alerts || [];
  } else {
    const data = await getStatic("alerts");
    rows = (data.alerts || []).filter((a) => signal === "ALL" || a.price_signal === signal).slice(0, 40);
  }

  const body = document.getElementById("alertsBody");
  if (!rows.length) {
    body.innerHTML = `<tr><td colspan="9" class="empty-cell">No sudden spikes or drops in this window.</td></tr>`;
    return;
  }

  body.innerHTML = rows
    .map((a) => {
      const badgeCls = a.price_signal === "SPIKE" ? "badge-spike" : "badge-drop";
      const nearby = a.best_nearby_mandi
        ? `${a.best_nearby_mandi} (+${fmtINR(a.nearby_gain_inr)})`
        : "—";
      return `
        <tr>
          <td>${a.arrival_date}</td>
          <td>${a.market_canonical}</td>
          <td><strong>${a.commodity_canonical}</strong></td>
          <td>${fmtINR(a.modal_price)}</td>
          <td>${fmtINR(a.rolling_7d_avg)}</td>
          <td class="${a.price_signal === "SPIKE" ? "text-up" : "text-down"}"><strong>${fmtPct(a.pct_vs_7d_avg)}</strong></td>
          <td><span class="badge ${badgeCls}">${a.price_signal}</span></td>
          <td>${a.rainfall_mm ?? 0}</td>
          <td>${nearby}</td>
        </tr>`;
    })
    .join("");
}

async function loadNearby() {
  const commodity = document.getElementById("commoditySelect").value || "";
  const market = document.getElementById("marketSelect").value || "";
  let opps;

  if (dataMode === "api") {
    const qs = new URLSearchParams({ limit: "35" });
    if (market) qs.set("market", market);
    if (market && commodity) qs.set("commodity", commodity);
    const data = await fetchJSON(`/api/nearby?${qs.toString()}`);
    opps = data.opportunities || [];
  } else {
    const data = await getStatic("nearby");
    opps = (data.opportunities || [])
      .filter((o) => (!market || o.market_canonical === market) && (!(market && commodity) || o.commodity_canonical === commodity))
      .slice(0, 35);
  }

  const body = document.getElementById("nearbyBody");
  if (!opps.length) {
    body.innerHTML = `<tr><td colspan="7" class="empty-cell">No higher-paying nearby mandi found for current filters.</td></tr>`;
    return;
  }

  body.innerHTML = opps
    .map(
      (o) => `
      <tr>
        <td>${o.market_canonical}</td>
        <td><strong>${o.commodity_canonical}</strong></td>
        <td>${fmtINR(o.modal_price)}</td>
        <td class="text-info"><strong>${o.best_nearby_mandi}</strong></td>
        <td>${fmtINR(o.best_nearby_price)}</td>
        <td class="text-good"><strong>+${fmtINR(o.nearby_gain_inr)}</strong></td>
        <td>${o.nearby_distance_km} km</td>
      </tr>`
    )
    .join("");
}

async function loadQuarantine() {
  const data = dataMode === "api" ? await fetchJSON("/api/quarantine?limit=25") : await getStatic("quarantine");
  const reasons = data.reason_counts || {};
  const labels = Object.keys(reasons);
  const counts = Object.values(reasons);

  if (typeof Chart !== "undefined" && labels.length) {
    const ctx = document.getElementById("dqChart").getContext("2d");
    if (dqChart) dqChart.destroy();
    dqChart = new Chart(ctx, {
      type: "bar",
      data: {
        labels,
        datasets: [
          {
            label: "Bad Records",
            data: counts,
            backgroundColor: ["#facc15", "#f97316", "#ef4444", "#a855f7", "#38bdf8", "#22c55e"],
            borderRadius: 6,
          },
        ],
      },
      options: {
        indexAxis: "y",
        responsive: true,
        maintainAspectRatio: false,
        plugins: { legend: { display: false } },
        scales: {
          x: { ticks: { color: "#94a3b8" }, grid: { color: "rgba(36,50,72,0.5)" } },
          y: { ticks: { color: "#cbd5e1", font: { size: 11 } }, grid: { display: false } },
        },
      },
    });
  }

  const body = document.getElementById("quarantineBody");
  if (!data.sample_bad_records.length) {
    body.innerHTML = `<tr><td colspan="7" class="empty-cell">No quarantined records found.</td></tr>`;
    return;
  }

  body.innerHTML = data.sample_bad_records
    .slice(0, 25)
    .map((r) => {
      const tags = (r.dq_reasons || "")
        .split("|")
        .filter(Boolean)
        .map((t) => `<span class="badge badge-reason">${t}</span>`)
        .join("");
      return `
        <tr>
          <td>${r.arrival_date || "--"}</td>
          <td>${r.raw_market || "--"}</td>
          <td>${r.raw_commodity || "--"}</td>
          <td>${r.raw_min_price ?? "null"}</td>
          <td>${r.raw_max_price ?? "null"}</td>
          <td><strong>${r.raw_modal_price ?? "null"}</strong></td>
          <td>${tags}</td>
        </tr>`;
    })
    .join("");
}

async function refreshAll() {
  staticCache = {};
  await Promise.all([loadOverview(), loadTrends(), loadAlerts(), loadNearby(), loadQuarantine()]);
}

document.addEventListener("DOMContentLoaded", async () => {
  setupTabs();
  try {
    await detectMode();
    await loadFilters();
    await refreshAll();
  } catch (err) {
    console.error("Dashboard load error:", err);
  }

  ["commoditySelect", "marketSelect", "daysSelect", "signalSelect"].forEach((id) => {
    document.getElementById(id).addEventListener("change", () => {
      loadTrends();
      loadAlerts();
      loadNearby();
    });
  });

  document.getElementById("refreshBtn").addEventListener("click", refreshAll);
});
