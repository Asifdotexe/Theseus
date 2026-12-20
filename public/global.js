/**
 * global.js - Global Observatory (#global) charts & telemetry views.
 */

import { fetchLanguages } from "./api.js";

const COLORS = {
  seafoam: "oklch(68% 0.14 195)",
  ember: "oklch(72% 0.16 65)",
  nebula: "oklch(52% 0.22 285)",
  ice: "oklch(96% 0.003 255)",
  mist: "oklch(65% 0.015 255)",
  frost: "oklch(45% 0.015 255)",
  slate: "oklch(62% 0.09 165)",
  coral: "oklch(68% 0.15 25)",
  gold: "oklch(78% 0.14 85)",
};

const SERIES_PALETTE = [
  COLORS.seafoam,
  COLORS.ember,
  COLORS.nebula,
  COLORS.gold,
  COLORS.coral,
  COLORS.slate,
];

let sharedTooltip = null;
function getTooltip() {
  if (!sharedTooltip) {
    sharedTooltip = document.createElement("div");
    sharedTooltip.className = "obs-tooltip hidden";
    document.body.appendChild(sharedTooltip);
  }
  return sharedTooltip;
}

function showTip(event, html) {
  const tip = getTooltip();
  tip.innerHTML = html;
  tip.classList.remove("hidden");
  const x = Math.min(event.clientX + 14, window.innerWidth - 290);
  const y = Math.min(event.clientY + 14, window.innerHeight - 160);
  tip.style.left = `${x}px`;
  tip.style.top = `${y}px`;
}

function hideTip() {
  if (sharedTooltip) sharedTooltip.classList.add("hidden");
}

function makeSvg(container, width, height) {
  const d3 = window.d3;
  container.innerHTML = "";
  return d3
    .select(container)
    .append("svg")
    .attr("class", "obs-chart-svg")
    .attr("viewBox", `0 0 ${width} ${height}`)
    .attr("preserveAspectRatio", "xMidYMid meet");
}

function styleAxis(g) {
  g.selectAll("text")
    .attr("fill", COLORS.mist)
    .style("font-family", "var(--font-mono)")
    .style("font-size", "11px");
  g.selectAll("path, line").attr("stroke", "oklch(25% 0.01 260)");
}

export function renderGlobalObservatory(root, indexData, telemetryData) {
  const overall = indexData.macro_entropy?.overall_source || {};
  const surv12 = overall.survival_12m != null ? (overall.survival_12m * 100).toFixed(1) : "--";
  const halfLife = overall.half_life_months != null ? overall.half_life_months.toFixed(1) : "--";

  const botAvg = telemetryData.bot_share_avg || {};
  const surge = telemetryData.ai_telemetry?.monthly_surge || [];
  const peakSurge = surge.reduce(
    (best, d) => (d.coauthor_pct > (best?.coauthor_pct ?? -1) ? d : best),
    null
  );
  const bloat = telemetryData.dependency_bloat || [];
  const latestBloat = bloat[bloat.length - 1] || {};

  root.innerHTML = `
    <header class="obs-header">
      <h1>Global Observatory</h1>
      <p>How open-source code ages, turns over, and adopts automation across ${indexData.corpus_summary?.total_repos?.toLocaleString() || "1,846"} repositories (${indexData.quarter || "2026_Q4"}).</p>
    </header>

    <div class="telemetry-hero-strip">
      <div class="telemetry-stat primary">
        <div class="telemetry-stat-label">12-Month Source Survival</div>
        <div class="telemetry-stat-value">${surv12}%</div>
        <div class="telemetry-stat-sub">Median cohort half-life: ${halfLife} months</div>
      </div>
      <div class="telemetry-stat">
        <div class="telemetry-stat-label">Matched Bot Commit Share</div>
        <div class="telemetry-stat-value">${botAvg.curr_avg != null ? botAvg.curr_avg.toFixed(2) : "--"}%</div>
        <div class="telemetry-stat-sub">Up from ${botAvg.prev_avg != null ? botAvg.prev_avg.toFixed(2) : "--"}% (${telemetryData.window?.prev_label || "2025"})</div>
      </div>
      <div class="telemetry-stat">
        <div class="telemetry-stat-label">AI Co-Author Commit Peak</div>
        <div class="telemetry-stat-value">${peakSurge ? peakSurge.coauthor_pct.toFixed(1) : "--"}%</div>
        <div class="telemetry-stat-sub">Observed in ${peakSurge ? peakSurge.month : "--"} (explicit trailers)</div>
      </div>
      <div class="telemetry-stat">
        <div class="telemetry-stat-label">Median Direct Dependencies</div>
        <div class="telemetry-stat-value">${latestBloat.median_pkgs ?? "--"}</div>
        <div class="telemetry-stat-sub">Mean: ${latestBloat.mean_pkgs ?? "--"} pkgs/repo (${latestBloat.snap_year || "2026"})</div>
      </div>
    </div>

    <div class="obs-subtabs" role="tablist" aria-label="Global Observatory Sections">
      <button class="obs-subtab active" data-tab="survival" role="tab" aria-selected="true">Survival Curves</button>
      <button class="obs-subtab" data-tab="ecosystems" role="tab" aria-selected="false">Ecosystems &amp; Migrations</button>
      <button class="obs-subtab" data-tab="ai" role="tab" aria-selected="false">AI &amp; Bot Telemetry</button>
      <button class="obs-subtab" data-tab="retention" role="tab" aria-selected="false">Retention by Size</button>
    </div>

    <div id="global-tab-content"></div>
  `;

  const tabContent = root.querySelector("#global-tab-content");
  let activeTab = "survival";

  function renderActiveTab() {
    if (activeTab === "survival") renderSurvivalTab(tabContent, indexData);
    else if (activeTab === "ecosystems") renderEcosystemsTab(tabContent, telemetryData);
    else if (activeTab === "ai") renderAiTab(tabContent, telemetryData);
    else if (activeTab === "retention") renderRetentionTab(tabContent, telemetryData);
  }

  root.querySelectorAll(".obs-subtab").forEach((btn) => {
    btn.addEventListener("click", () => {
      root.querySelectorAll(".obs-subtab").forEach((b) => {
        b.classList.remove("active");
        b.setAttribute("aria-selected", "false");
      });
      btn.classList.add("active");
      btn.setAttribute("aria-selected", "true");
      activeTab = btn.dataset.tab;
      renderActiveTab();
    });
  });

  renderActiveTab();
}

/* ---------------- TAB 1: SURVIVAL CURVES ---------------- */
function renderSurvivalTab(container, indexData) {
  container.innerHTML = `
    <div class="obs-card">
      <div class="obs-card-head">
        <div>
          <h2 class="obs-card-title">Corpus Kaplan-Meier Survival Curves</h2>
          <p class="obs-card-sub">Surviving share of lines by cohort age (months). Hover to inspect cohort count and median survival.</p>
        </div>
        <div class="obs-pill-group" id="survival-group-toggle">
          <button class="obs-mini-btn active" data-group="category">Category</button>
          <button class="obs-mini-btn" data-group="era">Era (Pre-LLM vs AI)</button>
          <button class="obs-mini-btn" data-group="language">Top Languages</button>
          <button class="obs-mini-btn" data-group="bulk">Bulk Sensitivity</button>
        </div>
      </div>
      <div id="survival-legend" class="obs-chart-legend"></div>
      <div id="survival-chart"></div>
    </div>
  `;

  let group = "category";
  const draw = async () => {
    if (group === "language" && !indexData.by_language) {
      container.querySelector("#survival-chart").innerHTML =
        `<p class="obs-card-sub">Loading language survival curves…</p>`;
      const langData = await fetchLanguages();
      indexData.by_language = langData.by_language || {};
    }
    const seriesList = getSurvivalSeries(indexData, group);
    const legendEl = container.querySelector("#survival-legend");
    legendEl.innerHTML = seriesList
      .map(
        (s) =>
          `<span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${s.color}"></span>${s.label}${s.halfLife != null ? ` (t½ ${s.halfLife.toFixed(1)}m)` : ""}</span>`
      )
      .join("");
    drawMultiLineChart(
      container.querySelector("#survival-chart"),
      seriesList,
      {
        xKey: "age_months",
        yKey: "survival",
        xLabel: "Cohort Age (months)",
        yFormat: (v) => `${Math.round(v * 100)}%`,
        yDomain: [0, 1],
        maxX: 120,
        tooltipHtml: (pt, s) =>
          `<strong>${s.label}</strong><br>Age: ${pt.age_months}m<br>Mean survival: ${(pt.survival * 100).toFixed(1)}%<br>Median survival: ${((pt.median_survival ?? 0) * 100).toFixed(1)}%<br>Cohorts: ${(pt.n_cohorts ?? 0).toLocaleString()}`,
      }
    );
  };

  container.querySelector("#survival-group-toggle").addEventListener("click", (e) => {
    const btn = e.target.closest(".obs-mini-btn");
    if (!btn) return;
    container.querySelectorAll("#survival-group-toggle .obs-mini-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    group = btn.dataset.group;
    draw();
  });

  draw();
}

function getSurvivalSeries(indexData, group) {
  if (group === "category") {
    const cats = indexData.by_category || {};
    return [
      { key: "source", label: "Source", color: COLORS.seafoam },
      { key: "test", label: "Tests", color: COLORS.nebula },
      { key: "config_ci", label: "Config / CI", color: COLORS.ember },
      { key: "docs", label: "Docs", color: COLORS.gold },
    ]
      .filter((c) => cats[c.key]?.curve)
      .map((c) => ({
        label: c.label,
        color: c.color,
        halfLife: cats[c.key].half_life_months,
        data: cats[c.key].curve,
      }));
  }
  if (group === "era") {
    const era = indexData.macro_entropy?.pre_llm_vs_ai_era || {};
    return [
      { key: "pre_llm_2019_2022", label: "Pre-LLM (2019–2022)", color: COLORS.ember },
      { key: "ai_era_2023_2026", label: "AI-Era (2023–2026)", color: COLORS.seafoam },
    ]
      .filter((c) => era[c.key]?.curve)
      .map((c) => ({
        label: c.label,
        color: c.color,
        halfLife: era[c.key].half_life_months,
        data: era[c.key].curve,
      }));
  }
  if (group === "bulk") {
    const bulk = indexData.macro_entropy?.bulk_sensitivity || {};
    return [
      { key: "all_months", label: "All Months (Unfiltered)", color: COLORS.mist },
      { key: "excluding_bulk_months", label: "Excluding Bulk Events", color: COLORS.seafoam },
    ]
      .filter((c) => bulk[c.key]?.curve)
      .map((c) => ({
        label: c.label,
        color: c.color,
        halfLife: bulk[c.key].half_life_months,
        data: bulk[c.key].curve,
      }));
  }
  // Top languages by n_series
  const langs = Object.entries(indexData.by_language || {})
    .filter(([, v]) => v?.curve?.length)
    .sort((a, b) => (b[1].n_series || 0) - (a[1].n_series || 0))
    .slice(0, 6);
  return langs.map(([name, obj], idx) => ({
    label: name.toUpperCase(),
    color: SERIES_PALETTE[idx % SERIES_PALETTE.length],
    halfLife: obj.half_life_months,
    data: obj.curve,
  }));
}

function drawMultiLineChart(container, seriesList, opts) {
  const d3 = window.d3;
  const W = 880;
  const H = 360;
  const m = { top: 20, right: 28, bottom: 44, left: 56 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const allPts = seriesList.flatMap((s) =>
    s.data.filter((d) => opts.maxX == null || d[opts.xKey] <= opts.maxX)
  );
  if (!allPts.length) {
    container.innerHTML = `<p class="obs-card-sub">No curve data available.</p>`;
    return;
  }

  const x = d3
    .scaleLinear()
    .domain(d3.extent(allPts, (d) => d[opts.xKey]))
    .range([0, iw]);
  const y = d3
    .scaleLinear()
    .domain(opts.yDomain || [0, d3.max(allPts, (d) => d[opts.yKey]) * 1.1])
    .range([ih, 0]);

  g.append("g")
    .attr("transform", `translate(0,${ih})`)
    .call(d3.axisBottom(x).ticks(8))
    .call(styleAxis);

  g.append("g")
    .call(d3.axisLeft(y).ticks(5).tickFormat(opts.yFormat || ((d) => d)))
    .call(styleAxis);

  if (opts.xLabel) {
    g.append("text")
      .attr("x", iw / 2)
      .attr("y", ih + 36)
      .attr("text-anchor", "middle")
      .attr("fill", COLORS.frost)
      .style("font-size", "11px")
      .text(opts.xLabel);
  }

  const line = d3
    .line()
    .x((d) => x(d[opts.xKey]))
    .y((d) => y(d[opts.yKey]))
    .curve(d3.curveMonotoneX);

  seriesList.forEach((s) => {
    const pts = s.data.filter((d) => opts.maxX == null || d[opts.xKey] <= opts.maxX);
    g.append("path")
      .datum(pts)
      .attr("fill", "none")
      .attr("stroke", s.color)
      .attr("stroke-width", 2.2)
      .attr("d", line);

    g.selectAll(null)
      .data(pts.filter((_, i) => i % Math.max(1, Math.floor(pts.length / 24)) === 0))
      .enter()
      .append("circle")
      .attr("cx", (d) => x(d[opts.xKey]))
      .attr("cy", (d) => y(d[opts.yKey]))
      .attr("r", 3.5)
      .attr("fill", s.color)
      .style("cursor", "crosshair")
      .on("mousemove", (event, d) => showTip(event, opts.tooltipHtml(d, s)))
      .on("mouseleave", hideTip);
  });
}

/* ---------------- TAB 2: ECOSYSTEMS & MIGRATIONS ---------------- */
function renderEcosystemsTab(container, telemetry) {
  container.innerHTML = `
    <div class="obs-grid-2">
      <div class="obs-card">
        <div class="obs-card-head">
          <div>
            <h2 class="obs-card-title">Language Share Shifts (${telemetry.window?.prev_label || "2025"} → ${telemetry.window?.curr_label || "2026"})</h2>
            <p class="obs-card-sub">Top gainers &amp; decliners in percentage-point share (delta_pp).</p>
          </div>
        </div>
        <div id="lang-shifts-chart"></div>
        <div id="lang-shifts-callout"></div>
      </div>

      <div class="obs-card">
        <div class="obs-card-head">
          <div>
            <h2 class="obs-card-title">Dependency Bloat Over Time</h2>
            <p class="obs-card-sub">Median vs. Mean direct packages declared per repository (2010–2026).</p>
          </div>
        </div>
        <div class="obs-chart-legend">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>Median pkgs/repo</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>Mean pkgs/repo (skew)</span>
        </div>
        <div id="dep-bloat-chart"></div>
      </div>

      <div class="obs-card full-span">
        <div class="obs-card-head">
          <div>
            <h2 class="obs-card-title">Ecosystem Tooling Migrations</h2>
            <p class="obs-card-sub">Declared repository counts across incumbents and modern challengers (2010–2026).</p>
          </div>
          <div class="obs-pill-group" id="migration-eco-tabs">
            <button class="obs-mini-btn active" data-eco="python">Python</button>
            <button class="obs-mini-btn" data-eco="js">JS / TS</button>
            <button class="obs-mini-btn" data-eco="rust">Rust</button>
            <button class="obs-mini-btn" data-eco="go">Go</button>
          </div>
        </div>
        <div id="migrations-legend" class="obs-chart-legend"></div>
        <div id="migrations-chart"></div>
      </div>

      <div class="obs-card">
        <h2 class="obs-card-title">Top Declared Packages</h2>
        <p class="obs-card-sub">Most common dependencies across the corpus.</p>
        <div class="explorer-table-wrap" style="margin-top:0.75rem">
          <table class="explorer-table">
            <thead><tr><th>Package</th><th>Ecosystem</th><th>Repos</th></tr></thead>
            <tbody>
              ${(telemetry.top_packages || [])
                .slice(0, 10)
                .map(
                  (p) =>
                    `<tr><td class="explorer-repo-name">${p.package}</td><td>${p.ecosystem}</td><td>${p.repos_curr.toLocaleString()}</td></tr>`
                )
                .join("")}
            </tbody>
          </table>
        </div>
      </div>

      <div class="obs-card">
        <h2 class="obs-card-title">Fastest Package Movers</h2>
        <p class="obs-card-sub">Largest YoY net repository additions.</p>
        <div class="explorer-table-wrap" style="margin-top:0.75rem">
          <table class="explorer-table">
            <thead><tr><th>Package</th><th>Ecosystem</th><th>Delta</th><th>Total</th></tr></thead>
            <tbody>
              ${(telemetry.package_movers || [])
                .slice(0, 10)
                .map(
                  (p) =>
                    `<tr><td class="explorer-repo-name">${p.package}</td><td>${p.ecosystem}</td><td style="color:${COLORS.seafoam}">+${p.delta}</td><td>${p.repos_curr.toLocaleString()}</td></tr>`
                )
                .join("")}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  `;

  drawLanguageShifts(
    container.querySelector("#lang-shifts-chart"),
    container.querySelector("#lang-shifts-callout"),
    telemetry.language_shifts || []
  );

  const bloat = telemetry.dependency_bloat || [];
  drawMultiLineChart(
    container.querySelector("#dep-bloat-chart"),
    [
      { label: "Median", color: COLORS.seafoam, data: bloat.map((d) => ({ x: d.snap_year, y: d.median_pkgs, ...d })) },
      { label: "Mean", color: COLORS.ember, data: bloat.map((d) => ({ x: d.snap_year, y: d.mean_pkgs, ...d })) },
    ],
    {
      xKey: "x",
      yKey: "y",
      xLabel: "Snapshot Year",
      yDomain: [0, (window.d3.max(bloat, (d) => d.mean_pkgs) || 100) * 1.1],
      tooltipHtml: (pt, s) =>
        `<strong>${s.label} (${pt.snap_year})</strong><br>Median: ${pt.median_pkgs} pkgs<br>Mean: ${pt.mean_pkgs} pkgs`,
    }
  );

  let activeEco = "python";
  const drawMig = () => {
    const rows = telemetry.stack_migrations?.[activeEco] || [];
    if (!rows.length) return;
    const keys = Object.keys(rows[0]).filter((k) => k !== "snap_year");
    // Pick top 6 packages by latest count
    const latest = rows[rows.length - 1];
    const topKeys = keys.sort((a, b) => (latest[b] || 0) - (latest[a] || 0)).slice(0, 6);
    const series = topKeys.map((k, idx) => ({
      label: k,
      color: SERIES_PALETTE[idx % SERIES_PALETTE.length],
      data: rows.map((r) => ({ snap_year: r.snap_year, count: r[k] || 0 })),
    }));
    container.querySelector("#migrations-legend").innerHTML = series
      .map((s) => `<span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${s.color}"></span>${s.label}</span>`)
      .join("");
    drawMultiLineChart(container.querySelector("#migrations-chart"), series, {
      xKey: "snap_year",
      yKey: "count",
      xLabel: "Snapshot Year",
      tooltipHtml: (pt, s) => `<strong>${s.label}</strong> (${pt.snap_year})<br>Repos: ${pt.count.toLocaleString()}`,
    });
  };

  container.querySelector("#migration-eco-tabs").addEventListener("click", (e) => {
    const btn = e.target.closest(".obs-mini-btn");
    if (!btn) return;
    container.querySelectorAll("#migration-eco-tabs .obs-mini-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    activeEco = btn.dataset.eco;
    drawMig();
  });
  drawMig();
}

function drawLanguageShifts(container, calloutEl, shifts) {
  const d3 = window.d3;
  const sorted = [...shifts].sort((a, b) => b.delta_pp - a.delta_pp);
  const top = [...sorted.slice(0, 6), ...sorted.slice(-6).reverse()].filter(
    (v, i, arr) => arr.findIndex((x) => x.language === v.language) === i
  );
  top.sort((a, b) => a.delta_pp - b.delta_pp);

  const htmlOutlier = shifts.find((d) => d.language === "HTML" || d.outlier_note);
  if (htmlOutlier) {
    calloutEl.innerHTML = `<div class="obs-callout"><strong>Outlier note (HTML):</strong> ${htmlOutlier.outlier_note || "HTML share spike driven by single-repo halfrost/LeetCode-Go static output."}</div>`;
  }

  const W = 480;
  const H = 340;
  const m = { top: 12, right: 32, bottom: 32, left: 95 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const maxAbs = d3.max(top, (d) => Math.abs(d.delta_pp)) || 5;
  const x = d3.scaleLinear().domain([-maxAbs, maxAbs]).range([0, iw]);
  const y = d3.scaleBand().domain(top.map((d) => d.language)).range([ih, 0]).padding(0.28);

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5)).call(styleAxis);
  g.append("g").call(d3.axisLeft(y)).call(styleAxis);

  g.append("line")
    .attr("x1", x(0))
    .attr("x2", x(0))
    .attr("y1", 0)
    .attr("y2", ih)
    .attr("stroke", COLORS.frost);

  g.selectAll("rect")
    .data(top)
    .enter()
    .append("rect")
    .attr("x", (d) => (d.delta_pp >= 0 ? x(0) : x(d.delta_pp)))
    .attr("y", (d) => y(d.language))
    .attr("width", (d) => Math.abs(x(d.delta_pp) - x(0)))
    .attr("height", y.bandwidth())
    .attr("rx", 2)
    .attr("fill", (d) => (d.delta_pp >= 0 ? COLORS.seafoam : COLORS.ember))
    .on("mousemove", (event, d) =>
      showTip(
        event,
        `<strong>${d.language}</strong><br>${d.share_prev}% → ${d.share_curr}%<br>Delta: ${d.delta_pp > 0 ? "+" : ""}${d.delta_pp} pp`
      )
    )
    .on("mouseleave", hideTip);
}

/* ---------------- TAB 3: AI & BOT TELEMETRY ---------------- */
function renderAiTab(container, telemetry) {
  const ai = telemetry.ai_telemetry || {};
  container.innerHTML = `
    <div class="obs-grid-2">
      <div class="obs-card">
        <div class="obs-card-head">
          <div>
            <h2 class="obs-card-title">Bot Commit Share (${telemetry.window?.prev_label || "2025"} vs ${telemetry.window?.curr_label || "2026"})</h2>
            <p class="obs-card-sub">Monthly matched bot commit percentage.</p>
          </div>
        </div>
        <div class="obs-chart-legend">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.frost}"></span>${telemetry.window?.prev_label || "2025"} (${telemetry.bot_share_avg?.prev_avg ?? "--"}% avg)</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>${telemetry.window?.curr_label || "2026"} (${telemetry.bot_share_avg?.curr_avg ?? "--"}% avg)</span>
        </div>
        <div id="bot-share-chart"></div>
      </div>

      <div class="obs-card">
        <div class="obs-card-head">
          <div>
            <h2 class="obs-card-title">AI Adoption Surge</h2>
            <p class="obs-card-sub">Co-authored trailers vs. autonomous AI bots (% of commits).</p>
          </div>
        </div>
        <div class="obs-chart-legend">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>AI Co-authored</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>Autonomous AI Bots</span>
        </div>
        <div id="ai-surge-chart"></div>
      </div>

      <div class="obs-card">
        <h2 class="obs-card-title">Observable AI Agent Share</h2>
        <p class="obs-card-sub">Share of trailer/bot-attributed commits (excludes silent IDE autocomplete).</p>
        <div id="ai-agents-chart" style="margin-top:0.75rem"></div>
      </div>

      <div class="obs-card">
        <h2 class="obs-card-title">AI by Language × Era</h2>
        <p class="obs-card-sub">AI commit share comparing Pre-2018 vs. 2023–2026 cohorts.</p>
        <div class="obs-chart-legend" style="margin-top:0.5rem">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>Pre-2018 Cohort</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>AI-Era (2023–2026)</span>
        </div>
        <div id="ai-lang-era-chart"></div>
      </div>

      <div class="obs-card full-span">
        <h2 class="obs-card-title">Commit Hygiene by AI Adoption Tier</h2>
        <p class="obs-card-sub">Comparing Zero-AI, Low-AI, and High-AI repositories across four workflow metrics.</p>
        <div id="ai-hygiene-grid" class="obs-grid-2" style="margin-top:1rem"></div>
      </div>
    </div>
  `;

  // 1. Bot Share Monthly
  const botRows = (telemetry.bot_share_monthly || []).map((d, i) => ({ ...d, idx: i }));
  drawMultiLineChart(
    container.querySelector("#bot-share-chart"),
    [
      { label: telemetry.window?.prev_label || "2025", color: COLORS.frost, data: botRows.map((d) => ({ x: d.idx, y: d.prev_pct, ...d })) },
      { label: telemetry.window?.curr_label || "2026", color: COLORS.seafoam, data: botRows.map((d) => ({ x: d.idx, y: d.curr_pct, ...d })) },
    ],
    {
      xKey: "x",
      yKey: "y",
      xLabel: "Month Index (Dec → Nov)",
      yFormat: (v) => `${v}%`,
      tooltipHtml: (pt, s) => `<strong>${s.label} · ${pt.month}</strong><br>Bot share: ${pt.y}%`,
    }
  );

  // 2. AI Surge
  const surgeRows = (ai.monthly_surge || []).map((d, i) => ({ ...d, idx: i }));
  drawMultiLineChart(
    container.querySelector("#ai-surge-chart"),
    [
      { label: "AI Co-authored", color: COLORS.ember, data: surgeRows.map((d) => ({ x: d.idx, y: d.coauthor_pct, ...d })) },
      { label: "Autonomous Bots", color: COLORS.nebula, data: surgeRows.map((d) => ({ x: d.idx, y: d.autonomous_bot_pct, ...d })) },
    ],
    {
      xKey: "x",
      yKey: "y",
      xLabel: "Months (2025-01 → 2026-12)",
      yFormat: (v) => `${v}%`,
      tooltipHtml: (pt, s) => `<strong>${s.label} (${pt.month})</strong><br>Share: ${pt.y}%`,
    }
  );

  // 3. Agent Share horizontal bars
  drawHorizontalBars(container.querySelector("#ai-agents-chart"), ai.agents_share || []);

  // 4. Language x Era Dumbbell
  drawDumbbell(container.querySelector("#ai-lang-era-chart"), ai.by_language_era || []);

  // 5. Hygiene 4-panel
  const hyg = ai.hygiene_by_tier || [];
  const metrics = [
    { key: "burst_5m_pct", label: "<5m Burst Commits %" },
    { key: "conventional_pct", label: "Conventional Commits %" },
    { key: "weekend_pct", label: "Weekend Commits %" },
    { key: "explicit_revert_pct", label: "Explicit Revert %" },
  ];
  const hygGrid = container.querySelector("#ai-hygiene-grid");
  metrics.forEach((m) => {
    const panel = document.createElement("div");
    panel.innerHTML = `<div class="telemetry-stat-label">${m.label}</div><div class="hyg-slot"></div>`;
    hygGrid.appendChild(panel);
    drawSimpleBar(panel.querySelector(".hyg-slot"), hyg, m.key, m.label);
  });
}

function drawHorizontalBars(container, agents) {
  const d3 = window.d3;
  const rows = [...agents].sort((a, b) => a.share_pct - b.share_pct);
  const W = 460;
  const H = 260;
  const m = { top: 10, right: 48, bottom: 28, left: 100 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const x = d3.scaleLinear().domain([0, d3.max(rows, (d) => d.share_pct) || 100]).range([0, iw]);
  const y = d3.scaleBand().domain(rows.map((d) => d.agent)).range([ih, 0]).padding(0.28);

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5)).call(styleAxis);
  g.append("g").call(d3.axisLeft(y)).call(styleAxis);

  g.selectAll("rect")
    .data(rows)
    .enter()
    .append("rect")
    .attr("x", 0)
    .attr("y", (d) => y(d.agent))
    .attr("width", (d) => x(d.share_pct))
    .attr("height", y.bandwidth())
    .attr("rx", 3)
    .attr("fill", COLORS.seafoam)
    .on("mousemove", (event, d) =>
      showTip(event, `<strong>${d.agent}</strong><br>${d.share_pct}% (${d.commits.toLocaleString()} commits)`)
    )
    .on("mouseleave", hideTip);
}

function drawDumbbell(container, rows) {
  const d3 = window.d3;
  const W = 460;
  const H = 280;
  const m = { top: 12, right: 24, bottom: 32, left: 95 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const maxVal = d3.max(rows, (d) => Math.max(d.pre_2018_pct, d.ai_era_pct)) || 20;
  const x = d3.scaleLinear().domain([0, maxVal * 1.15]).range([0, iw]);
  const y = d3.scaleBand().domain(rows.map((d) => d.language)).range([ih, 0]).padding(0.35);

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickFormat((v) => `${v}%`)).call(styleAxis);
  g.append("g").call(d3.axisLeft(y)).call(styleAxis);

  rows.forEach((d) => {
    const cy = y(d.language) + y.bandwidth() / 2;
    g.append("line")
      .attr("x1", x(d.pre_2018_pct))
      .attr("x2", x(d.ai_era_pct))
      .attr("y1", cy)
      .attr("y2", cy)
      .attr("stroke", COLORS.frost)
      .attr("stroke-width", 2);

    g.append("circle").attr("cx", x(d.pre_2018_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.ember)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>Pre-2018: ${d.pre_2018_pct}%`))
      .on("mouseleave", hideTip);

    g.append("circle").attr("cx", x(d.ai_era_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.seafoam)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>AI-Era: ${d.ai_era_pct}%`))
      .on("mouseleave", hideTip);
  });
}

function drawSimpleBar(container, rows, key, label) {
  const d3 = window.d3;
  const W = 400;
  const H = 190;
  const m = { top: 10, right: 16, bottom: 34, left: 42 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const x = d3.scaleBand().domain(rows.map((d) => d.tier)).range([0, iw]).padding(0.32);
  const y = d3.scaleLinear().domain([0, (d3.max(rows, (d) => d[key]) || 10) * 1.2]).range([ih, 0]);

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x)).call(styleAxis);
  g.append("g").call(d3.axisLeft(y).ticks(4).tickFormat((v) => `${v}%`)).call(styleAxis);

  g.selectAll("rect")
    .data(rows)
    .enter()
    .append("rect")
    .attr("x", (d) => x(d.tier))
    .attr("y", (d) => y(d[key]))
    .attr("width", x.bandwidth())
    .attr("height", (d) => ih - y(d[key]))
    .attr("rx", 3)
    .attr("fill", (_, i) => SERIES_PALETTE[i % SERIES_PALETTE.length])
    .on("mousemove", (e, d) => showTip(e, `<strong>${d.tier}</strong><br>${label}: ${d[key]}%`))
    .on("mouseleave", hideTip);
}

/* ---------------- TAB 4: RETENTION BY SIZE ---------------- */
function renderRetentionTab(container, telemetry) {
  const rows = telemetry.retention_by_size || [];
  container.innerHTML = `
    <div class="obs-card">
      <div class="obs-card-head">
        <div>
          <h2 class="obs-card-title">12-Month Retention by Repository Size Tier</h2>
          <p class="obs-card-sub">Slopegraph comparing ${telemetry.window?.prev_label || "2025"} vs. ${telemetry.window?.curr_label || "2026"} retention.</p>
        </div>
      </div>
      <div id="retention-slope-chart"></div>
    </div>
  `;

  const d3 = window.d3;
  const W = 760;
  const H = 360;
  const m = { top: 28, right: 170, bottom: 32, left: 170 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container.querySelector("#retention-slope-chart"), W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const vals = rows.flatMap((d) => [d.prev_pct, d.curr_pct]);
  const y = d3
    .scaleLinear()
    .domain([(d3.min(vals) || 70) - 3, (d3.max(vals) || 95) + 3])
    .range([ih, 0]);

  g.append("text").attr("x", 0).attr("y", -10).attr("fill", COLORS.mist).style("font-size", "12px").text(telemetry.window?.prev_label || "2025");
  g.append("text").attr("x", iw).attr("y", -10).attr("text-anchor", "end").attr("fill", COLORS.seafoam).style("font-size", "12px").text(telemetry.window?.curr_label || "2026");

  rows.forEach((d, idx) => {
    const color = SERIES_PALETTE[idx % SERIES_PALETTE.length];
    g.append("line")
      .attr("x1", 0)
      .attr("x2", iw)
      .attr("y1", y(d.prev_pct))
      .attr("y2", y(d.curr_pct))
      .attr("stroke", color)
      .attr("stroke-width", 2.5);

    g.append("circle").attr("cx", 0).attr("cy", y(d.prev_pct)).attr("r", 5).attr("fill", color);
    g.append("circle").attr("cx", iw).attr("cy", y(d.curr_pct)).attr("r", 5).attr("fill", color);

    g.append("text")
      .attr("x", -12)
      .attr("y", y(d.prev_pct) + 4)
      .attr("text-anchor", "end")
      .attr("fill", COLORS.mist)
      .style("font-size", "11px")
      .text(`${d.tier.split(" ")[0]} (${d.prev_pct}%)`);

    g.append("text")
      .attr("x", iw + 12)
      .attr("y", y(d.curr_pct) + 4)
      .attr("fill", COLORS.ice)
      .style("font-size", "11px")
      .text(`${d.curr_pct}% (n=${d.curr_repos})`);
  });
}
