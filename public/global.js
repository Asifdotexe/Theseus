/**
 * global.js - The Paradox (#global): focal plank-replacement visual,
 * unboxed typographic answers, and progressive drill-downs.
 */

import { fetchLanguages } from "./api.js";
import { attachRubberSegment } from "./ui.js";

const COLORS = {
  seafoam: "#9e3b24",
  ember: "#7d5628",
  nebula: "#234066",
  ice: "#1a1612",
  mist: "#544a3f",
  frost: "#665b4e",
  slate: "#4a4238",
  coral: "#8c2f1a",
  gold: "#946b2d",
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
  g.selectAll("path, line").attr("stroke", "rgba(31, 27, 22, 0.15)");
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
  const totalRepos = indexData.corpus_summary?.total_repos?.toLocaleString() || "1,846";

  root.innerHTML = `
    <header class="obs-header">
      <div class="greek-epigraph">Πλοῖον Θησέως · Plutarch, Life of Theseus</div>
      <h1>If every line of code is replaced, is it still the same ship?</h1>
      <p>Plutarch asked whether a ship whose planks are replaced one by one remains the same vessel. We tracked ${totalRepos} open-source codebases month by month to see how long original code actually survives.</p>
    </header>

    <section class="paradox-stage" aria-label="Original timber vs replaced planks">
      <div class="paradox-stage-head">
        <div>
          <h2 class="obs-card-title">The Paradox in Planks</h2>
          <p class="obs-card-sub">Share of original source lines still standing vs. replaced over time across ${totalRepos} repositories</p>
        </div>
        <div class="horizon-tabs" id="paradox-horizon-toggle" role="group" aria-label="Time horizon">
          <button class="horizon-btn" data-months="6">6 months</button>
          <button class="horizon-btn active" data-months="12">1 year</button>
          <button class="horizon-btn" data-months="24">2 years</button>
          <button class="horizon-btn" data-months="60">5 years</button>
          <button class="horizon-btn" data-months="120">10 years</button>
        </div>
      </div>

      <div id="paradox-bar" class="paradox-ship-stage">
        <div class="trireme-layers">
          <img src="assets/theseus_trireme.jpg" alt="Classical Greek trireme engraving showing original vs replaced planks" class="trireme-engraving trireme-replaced" width="1408" height="768" />
          <img src="assets/theseus_trireme.jpg" alt="" aria-hidden="true" class="trireme-engraving trireme-original" id="trireme-original-layer" width="1408" height="768" />
          <div class="trireme-plumb" id="trireme-plumb" aria-hidden="true"></div>
        </div>
        <div class="trireme-readout">
          <span id="trireme-orig-label" class="trireme-orig-label">Original timber: --</span>
          <span id="trireme-repl-label" class="trireme-repl-label">Replaced planks: --</span>
        </div>
      </div>

      <div class="paradox-figures">
        <div class="paradox-figure">
          <span class="paradox-q">Code still here after 1 year</span>
          <span class="paradox-val accent">${surv12}%</span>
          <span class="paradox-note">Median surviving share across cohorts</span>
        </div>
        <div class="paradox-figure">
          <span class="paradox-q">Time until half the ship is replaced</span>
          <span class="paradox-val">${halfLife} mo</span>
          <span class="paradox-note">Median cohort half-life across source files</span>
        </div>
        <div class="paradox-figure">
          <span class="paradox-q">Planks replaced by bots &amp; AI</span>
          <span class="paradox-val">${botAvg.curr_avg != null ? botAvg.curr_avg.toFixed(1) : "--"}% · ${peakSurge ? peakSurge.coauthor_pct.toFixed(1) : "--"}%</span>
          <span class="paradox-note">Bot share (${telemetryData.window?.curr_label || "2026"}) &amp; peak AI co-author (${peakSurge ? peakSurge.month : "--"}) · ${latestBloat.median_pkgs ?? "--"} median deps</span>
        </div>
      </div>
    </section>

    <section class="drilldown-stack" aria-label="Deep telemetry breakdowns">
      <div class="drilldown-intro">
        <span>Drill into the underlying measurements</span>
        <span class="drilldown-actions">
          <a href="#explore" class="philosophy-link">Browse all ${totalRepos} ships →</a>
        </span>
      </div>

      <details class="obs-drilldown" id="drill-survival">
        <summary>
          <span class="drill-title"><span class="chapter-num">Α</span>Survival by file type, era &amp; language</span>
          <span class="drill-hint">Tests vs. source, Pre-LLM vs. AI-Era, and top languages</span>
        </summary>
        <div class="drill-body" id="drill-survival-body"></div>
      </details>

      <details class="obs-drilldown" id="drill-ecosystems">
        <summary>
          <span class="drill-title"><span class="chapter-num">Β</span>How ecosystems &amp; packages shift</span>
          <span class="drill-hint">Language share shifts, Python/JS/Rust/Go migrations, and dependency growth</span>
        </summary>
        <div class="drill-body" id="drill-ecosystems-body"></div>
      </details>

      <details class="obs-drilldown" id="drill-ai">
        <summary>
          <span class="drill-title"><span class="chapter-num">Γ</span>Bots &amp; AI coding agents</span>
          <span class="drill-hint">Bot share, AI trailer surge, agent breakdown, and commit hygiene</span>
        </summary>
        <div class="drill-body" id="drill-ai-body"></div>
      </details>

      <details class="obs-drilldown" id="drill-retention">
        <summary>
          <span class="drill-title"><span class="chapter-num">Δ</span>Does repository size change survival?</span>
          <span class="drill-hint">1-year retention across Small, Medium, Large, and Monorepo codebases</span>
        </summary>
        <div class="drill-body" id="drill-retention-body"></div>
      </details>
    </section>
  `;

  // Render focal Paradox in Planks visual
  const curve = (overall.curve || []).filter((d) => d.age_months <= 120);
  const paradoxStage = root.querySelector("#paradox-bar");
  const horizonGroup = root.querySelector("#paradox-horizon-toggle");
  const horizonRubber = attachRubberSegment(horizonGroup);

  const findNearestIdx = (months) => {
    let bestIdx = 0;
    let bestDiff = Infinity;
    curve.forEach((d, i) => {
      const diff = Math.abs(d.age_months - months);
      if (diff < bestDiff) { bestDiff = diff; bestIdx = i; }
    });
    return bestIdx;
  };

  const syncHorizonTab = (months) => {
    horizonGroup.querySelectorAll(".horizon-btn").forEach((b) => {
      b.classList.toggle("active", parseInt(b.dataset.months, 10) === months);
    });
    horizonRubber?.sync(true);
  };

  const initIdx = findNearestIdx(12);
  horizonGroup.addEventListener("click", (e) => {
    const btn = e.target.closest(".horizon-btn");
    if (!btn) return;
    const months = parseInt(btn.dataset.months, 10);
    const idx = findNearestIdx(months);
    if (curve[idx]) {
      updateTriremeSplit(paradoxStage, curve[idx]);
      syncHorizonTab(months);
    }
  });

  if (curve[initIdx]) updateTriremeSplit(paradoxStage, curve[initIdx]);

  // Lazy-render each drilldown only when opened
  const rendered = new Set();
  const setupDrill = (id, renderFn) => {
    const el = root.querySelector(`#${id}`);
    el.addEventListener("toggle", () => {
      if (el.open && !rendered.has(id)) {
        rendered.add(id);
        renderFn(el.querySelector(".drill-body"));
      }
    });
  };

  setupDrill("drill-survival", (body) => renderSurvivalTab(body, indexData));
  setupDrill("drill-ecosystems", (body) => renderEcosystemsTab(body, telemetryData));
  setupDrill("drill-ai", (body) => renderAiTab(body, telemetryData));
  setupDrill("drill-retention", (body) => renderRetentionTab(body, telemetryData));
}

/* ---------------- FOCAL VISUAL: SHIP ENGRAVING AS LIVE PLANK SPLIT ---------------- */
function updateTriremeSplit(container, pt) {
  if (!container || !pt) return;
  const originalPct = Math.max(0, Math.min(100, pt.survival * 100));
  const replacedPct = 100 - originalPct;

  const origLayer = container.querySelector("#trireme-original-layer");
  const plumb = container.querySelector("#trireme-plumb");
  const origLabel = container.querySelector("#trireme-orig-label");
  const replLabel = container.querySelector("#trireme-repl-label");

  // Map 0-100% survival onto the actual ship hull bounds within the 16:9 canvas (~8% stern to ~92% prow)
  const hullPct = 8 + (originalPct / 100) * 84;
  const clipRight = 100 - hullPct;

  if (origLayer) {
    origLayer.style.clipPath = `inset(0 ${clipRight.toFixed(2)}% 0 0)`;
  }
  if (plumb) {
    plumb.style.left = `${hullPct.toFixed(2)}%`;
  }
  if (origLabel) {
    origLabel.textContent = `Original timber: ${originalPct.toFixed(1)}%`;
  }
  if (replLabel) {
    replLabel.textContent = `Replaced planks: ${replacedPct.toFixed(1)}% (${pt.age_months}m · ${(pt.n_cohorts || 0).toLocaleString()} cohorts)`;
  }
}

/* ---------------- DRILLDOWN 1: SURVIVAL CURVES ---------------- */
function renderSurvivalTab(container, indexData) {
  container.innerHTML = `
    <div class="obs-card-head">
      <div>
        <p class="obs-card-sub">Surviving share of lines by cohort age in months</p>
      </div>
      <div class="obs-pill-group" id="survival-group-toggle">
        <button class="obs-mini-btn active" data-group="category">File type</button>
        <button class="obs-mini-btn" data-group="era">Pre-LLM vs AI</button>
        <button class="obs-mini-btn" data-group="language">Top languages</button>
        <button class="obs-mini-btn" data-group="bulk">Bulk filter</button>
      </div>
    </div>
    <div id="survival-legend" class="obs-chart-legend"></div>
    <div id="survival-chart"></div>
  `;

  let group = "category";
  const draw = async () => {
    if (group === "language" && !indexData.by_language) {
      container.querySelector("#survival-chart").innerHTML =
        `<p class="obs-card-sub">Loading language survival curves</p>`;
      const langData = await fetchLanguages();
      indexData.by_language = langData.by_language || {};
    }
    const seriesList = getSurvivalSeries(indexData, group);
    const legendEl = container.querySelector("#survival-legend");
    legendEl.innerHTML = seriesList
      .map(
        (s) =>
          `<span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${s.color}"></span>${s.label}${s.halfLife != null ? ` (half-life ${s.halfLife.toFixed(1)}m)` : ""}</span>`
      )
      .join("");
    drawMultiLineChart(
      container.querySelector("#survival-chart"),
      seriesList,
      {
        xKey: "age_months",
        yKey: "survival",
        xLabel: "Months since line was written",
        yFormat: (v) => `${Math.round(v * 100)}%`,
        yDomain: [0, 1],
        maxX: 120,
        tooltipHtml: (pt, s) =>
          `<strong>${s.label}</strong><br>Age: ${pt.age_months}m<br>Mean survival: ${(pt.survival * 100).toFixed(1)}%<br>Median survival: ${((pt.median_survival ?? 0) * 100).toFixed(1)}%<br>Cohorts: ${(pt.n_cohorts ?? 0).toLocaleString()}`,
      }
    );
  };

  const survGroup = container.querySelector("#survival-group-toggle");
  attachRubberSegment(survGroup);
  survGroup.addEventListener("click", (e) => {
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
      { key: "all_months", label: "All months", color: COLORS.mist },
      { key: "excluding_bulk_months", label: "Excluding bulk rewrites", color: COLORS.seafoam },
    ]
      .filter((c) => bulk[c.key]?.curve)
      .map((c) => ({
        label: c.label,
        color: c.color,
        halfLife: bulk[c.key].half_life_months,
        data: bulk[c.key].curve,
      }));
  }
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
  const H = 340;
  const m = { top: 20, right: 28, bottom: 44, left: 56 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const allPts = seriesList.flatMap((s) =>
    s.data.filter((d) => opts.maxX == null || d[opts.xKey] <= opts.maxX)
  );
  if (!allPts.length) {
    container.innerHTML = `<p class="obs-card-sub">No curve data available</p>`;
    return;
  }

  const x = d3.scaleLinear().domain(d3.extent(allPts, (d) => d[opts.xKey])).range([0, iw]);
  const y = d3.scaleLinear().domain(opts.yDomain || [0, d3.max(allPts, (d) => d[opts.yKey]) * 1.1]).range([ih, 0]);

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(8)).call(styleAxis);
  g.append("g").call(d3.axisLeft(y).ticks(5).tickFormat(opts.yFormat || ((d) => d))).call(styleAxis);

  if (opts.xLabel) {
    g.append("text")
      .attr("x", iw / 2)
      .attr("y", ih + 36)
      .attr("text-anchor", "middle")
      .attr("fill", COLORS.frost)
      .style("font-size", "11px")
      .text(opts.xLabel);
  }

  const line = d3.line().x((d) => x(d[opts.xKey])).y((d) => y(d[opts.yKey])).curve(d3.curveMonotoneX);

  seriesList.forEach((s) => {
    const pts = s.data.filter((d) => opts.maxX == null || d[opts.xKey] <= opts.maxX);
    g.append("path").datum(pts).attr("fill", "none").attr("stroke", s.color).attr("stroke-width", 2).attr("d", line);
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

/* ---------------- DRILLDOWN 2: ECOSYSTEMS & MIGRATIONS ---------------- */
function renderEcosystemsTab(container, telemetry) {
  container.innerHTML = `
    <div class="obs-grid-2">
      <div class="obs-card">
        <h3 class="obs-card-title">Language Share Shifts (${telemetry.window?.prev_label || "2025"} → ${telemetry.window?.curr_label || "2026"})</h3>
        <p class="obs-card-sub">Percentage-point shift in total lines</p>
        <div id="lang-shifts-chart"></div>
        <div id="lang-shifts-callout"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">External Packages per Ship</h3>
        <p class="obs-card-sub">Median vs. mean direct dependencies (2010–2026)</p>
        <div class="obs-chart-legend">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>Median packages</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>Mean packages</span>
        </div>
        <div id="dep-bloat-chart"></div>
      </div>

      <div class="obs-card full-span">
        <div class="obs-card-head">
          <div>
            <h3 class="obs-card-title">Tooling Migrations</h3>
            <p class="obs-card-sub">Repositories declaring each package over time</p>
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
        <h3 class="obs-card-title">Most Common Packages</h3>
        <div class="explorer-table-wrap" style="margin-top:12px">
          <table class="explorer-table">
            <thead><tr><th>Package</th><th>Ecosystem</th><th>Repos</th></tr></thead>
            <tbody>
              ${(telemetry.top_packages || []).slice(0, 10).map((p) => `<tr><td class="explorer-repo-name">${p.package}</td><td>${p.ecosystem}</td><td>${p.repos_curr.toLocaleString()}</td></tr>`).join("")}
            </tbody>
          </table>
        </div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">Fastest Growing Packages</h3>
        <div class="explorer-table-wrap" style="margin-top:12px">
          <table class="explorer-table">
            <thead><tr><th>Package</th><th>Ecosystem</th><th>Added</th><th>Total</th></tr></thead>
            <tbody>
              ${(telemetry.package_movers || []).slice(0, 10).map((p) => `<tr><td class="explorer-repo-name">${p.package}</td><td>${p.ecosystem}</td><td style="color:${COLORS.seafoam}">+${p.delta}</td><td>${p.repos_curr.toLocaleString()}</td></tr>`).join("")}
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
      xLabel: "Snapshot year",
      yDomain: [0, (window.d3.max(bloat, (d) => d.mean_pkgs) || 100) * 1.1],
      tooltipHtml: (pt, s) => `<strong>${s.label} (${pt.snap_year})</strong><br>Median: ${pt.median_pkgs} pkgs<br>Mean: ${pt.mean_pkgs} pkgs`,
    }
  );

  let activeEco = "python";
  const drawMig = () => {
    const rows = telemetry.stack_migrations?.[activeEco] || [];
    if (!rows.length) return;
    const keys = Object.keys(rows[0]).filter((k) => k !== "snap_year");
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
      xLabel: "Snapshot year",
      tooltipHtml: (pt, s) => `<strong>${s.label}</strong> (${pt.snap_year})<br>Repos: ${pt.count.toLocaleString()}`,
    });
  };

  const ecoGroup = container.querySelector("#migration-eco-tabs");
  attachRubberSegment(ecoGroup);
  ecoGroup.addEventListener("click", (e) => {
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
    calloutEl.innerHTML = `<div class="obs-callout"><strong>Outlier (HTML):</strong> ${htmlOutlier.outlier_note || "Driven by single-repo halfrost/LeetCode-Go static output."}</div>`;
  }

  const W = 480;
  const H = 320;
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
  g.append("line").attr("x1", x(0)).attr("x2", x(0)).attr("y1", 0).attr("y2", ih).attr("stroke", COLORS.frost);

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
      showTip(event, `<strong>${d.language}</strong><br>${d.share_prev}% → ${d.share_curr}%<br>Delta: ${d.delta_pp > 0 ? "+" : ""}${d.delta_pp} pp`)
    )
    .on("mouseleave", hideTip);
}

/* ---------------- DRILLDOWN 3: AI & BOT TELEMETRY ---------------- */
function renderAiTab(container, telemetry) {
  const ai = telemetry.ai_telemetry || {};
  container.innerHTML = `
    <div class="obs-grid-2">
      <div class="obs-card">
        <h3 class="obs-card-title">Bot Commit Share (${telemetry.window?.prev_label || "2025"} vs ${telemetry.window?.curr_label || "2026"})</h3>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.frost}"></span>${telemetry.window?.prev_label || "2025"} (${telemetry.bot_share_avg?.prev_avg ?? "--"}% avg)</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>${telemetry.window?.curr_label || "2026"} (${telemetry.bot_share_avg?.curr_avg ?? "--"}% avg)</span>
        </div>
        <div id="bot-share-chart"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">AI Adoption Surge</h3>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>AI co-authored</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>Autonomous AI bots</span>
        </div>
        <div id="ai-surge-chart"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">Observable AI Agent Share</h3>
        <p class="obs-card-sub">Explicit trailer/bot attribution (excludes silent autocomplete)</p>
        <div id="ai-agents-chart" style="margin-top:12px"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">AI Share by Language &amp; Era</h3>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>Pre-2018</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>2023–2026</span>
        </div>
        <div id="ai-lang-era-chart"></div>
      </div>

      <div class="obs-card full-span">
        <h3 class="obs-card-title">Commit Hygiene by AI Tier</h3>
        <div id="ai-hygiene-grid" class="obs-grid-2" style="margin-top:12px"></div>
      </div>
    </div>
  `;

  const botRows = (telemetry.bot_share_monthly || []).map((d, i) => ({ ...d, idx: i }));
  drawMultiLineChart(
    container.querySelector("#bot-share-chart"),
    [
      { label: telemetry.window?.prev_label || "2025", color: COLORS.frost, data: botRows.map((d) => ({ x: d.idx, y: d.prev_pct, ...d })) },
      { label: telemetry.window?.curr_label || "2026", color: COLORS.seafoam, data: botRows.map((d) => ({ x: d.idx, y: d.curr_pct, ...d })) },
    ],
    { xKey: "x", yKey: "y", xLabel: "Month index (Dec → Nov)", yFormat: (v) => `${v}%`, tooltipHtml: (pt, s) => `<strong>${s.label} · ${pt.month}</strong><br>Bot share: ${pt.y}%` }
  );

  const surgeRows = (ai.monthly_surge || []).map((d, i) => ({ ...d, idx: i }));
  drawMultiLineChart(
    container.querySelector("#ai-surge-chart"),
    [
      { label: "AI co-authored", color: COLORS.ember, data: surgeRows.map((d) => ({ x: d.idx, y: d.coauthor_pct, ...d })) },
      { label: "Autonomous bots", color: COLORS.nebula, data: surgeRows.map((d) => ({ x: d.idx, y: d.autonomous_bot_pct, ...d })) },
    ],
    { xKey: "x", yKey: "y", xLabel: "Months (2025-01 → 2026-12)", yFormat: (v) => `${v}%`, tooltipHtml: (pt, s) => `<strong>${s.label} (${pt.month})</strong><br>Share: ${pt.y}%` }
  );

  drawHorizontalBars(container.querySelector("#ai-agents-chart"), ai.agents_share || []);
  drawDumbbell(container.querySelector("#ai-lang-era-chart"), ai.by_language_era || []);

  const hyg = ai.hygiene_by_tier || [];
  const metrics = [
    { key: "burst_5m_pct", label: "<5m burst commits %" },
    { key: "conventional_pct", label: "Conventional commits %" },
    { key: "weekend_pct", label: "Weekend commits %" },
    { key: "explicit_revert_pct", label: "Explicit revert %" },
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
  const H = 250;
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
    .attr("rx", 2)
    .attr("fill", COLORS.seafoam)
    .on("mousemove", (event, d) => showTip(event, `<strong>${d.agent}</strong><br>${d.share_pct}% (${d.commits.toLocaleString()} commits)`))
    .on("mouseleave", hideTip);
}

function drawDumbbell(container, rows) {
  const d3 = window.d3;
  const W = 460;
  const H = 270;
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
    g.append("line").attr("x1", x(d.pre_2018_pct)).attr("x2", x(d.ai_era_pct)).attr("y1", cy).attr("y2", cy).attr("stroke", COLORS.frost).attr("stroke-width", 2);
    g.append("circle").attr("cx", x(d.pre_2018_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.ember)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>Pre-2018: ${d.pre_2018_pct}%`))
      .on("mouseleave", hideTip);
    g.append("circle").attr("cx", x(d.ai_era_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.seafoam)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>2023–2026: ${d.ai_era_pct}%`))
      .on("mouseleave", hideTip);
  });
}

function drawSimpleBar(container, rows, key, label) {
  const d3 = window.d3;
  const W = 400;
  const H = 180;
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
    .attr("rx", 2)
    .attr("fill", (_, i) => SERIES_PALETTE[i % SERIES_PALETTE.length])
    .on("mousemove", (e, d) => showTip(e, `<strong>${d.tier}</strong><br>${label}: ${d[key]}%`))
    .on("mouseleave", hideTip);
}

/* ---------------- DRILLDOWN 4: RETENTION BY SIZE ---------------- */
function renderRetentionTab(container, telemetry) {
  const rows = telemetry.retention_by_size || [];
  container.innerHTML = `<div id="retention-slope-chart"></div>`;

  const d3 = window.d3;
  const W = 760;
  const H = 320;
  const m = { top: 28, right: 170, bottom: 28, left: 170 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container.querySelector("#retention-slope-chart"), W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const vals = rows.flatMap((d) => [d.prev_pct, d.curr_pct]);
  const y = d3.scaleLinear().domain([(d3.min(vals) || 70) - 3, (d3.max(vals) || 95) + 3]).range([ih, 0]);

  g.append("text").attr("x", 0).attr("y", -10).attr("fill", COLORS.mist).style("font-size", "12px").text(telemetry.window?.prev_label || "2025");
  g.append("text").attr("x", iw).attr("y", -10).attr("text-anchor", "end").attr("fill", COLORS.seafoam).style("font-size", "12px").text(telemetry.window?.curr_label || "2026");

  rows.forEach((d, idx) => {
    const color = SERIES_PALETTE[idx % SERIES_PALETTE.length];
    g.append("line").attr("x1", 0).attr("x2", iw).attr("y1", y(d.prev_pct)).attr("y2", y(d.curr_pct)).attr("stroke", color).attr("stroke-width", 2.2);
    g.append("circle").attr("cx", 0).attr("cy", y(d.prev_pct)).attr("r", 4.5).attr("fill", color);
    g.append("circle").attr("cx", iw).attr("cy", y(d.curr_pct)).attr("r", 4.5).attr("fill", color);
    g.append("text").attr("x", -12).attr("y", y(d.prev_pct) + 4).attr("text-anchor", "end").attr("fill", COLORS.mist).style("font-size", "11px").text(`${d.tier.split(" ")[0]} (${d.prev_pct}%)`);
    g.append("text").attr("x", iw + 12).attr("y", y(d.curr_pct) + 4).attr("fill", COLORS.ice).style("font-size", "11px").text(`${d.curr_pct}% (n=${d.curr_repos})`);
  });
}
