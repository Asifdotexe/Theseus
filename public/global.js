/**
 * global.js - The Paradox (#global): focal plank-replacement visual,
 * unboxed typographic answers, and progressive drill-downs.
 */

import { fetchLanguages } from "./api.js";
import { THEME as COLORS, SERIES_PALETTE } from "./theme.js";
import { attachRubberSegment, initAccordionGroup, initGooeyNav } from "./ui.js";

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

function styleAxis(g, { hideDomain = false } = {}) {
  g.selectAll("text")
    .attr("fill", COLORS.mist)
    .style("font-family", "var(--font-mono)")
    .style("font-size", "11px");
  g.selectAll("line").remove();
  const dom = g.selectAll("path.domain");
  if (hideDomain) dom.remove();
  else dom.attr("stroke", "rgba(26, 22, 18, 0.14)");
}

function addGrid(g, scale, span, { axis = "y", ticks = 5 } = {}) {
  const d3 = window.d3;
  const grid = g.append("g").attr("class", "swd-grid");
  const gen = axis === "y"
    ? d3.axisLeft(scale).ticks(ticks).tickSize(-span).tickFormat("")
    : d3.axisBottom(scale).ticks(ticks).tickSize(-span).tickFormat("");
  if (axis === "x") grid.attr("transform", `translate(0,${span})`);
  grid.call(gen);
  grid.selectAll("path.domain").remove();
  grid.selectAll("line")
    .attr("stroke", "rgba(26, 22, 18, 0.08)")
    .attr("stroke-dasharray", "2,3");
  return grid;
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
        <div class="paradox-figure paradox-figure-lead">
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
    const btns = [...horizonGroup.querySelectorAll(".horizon-btn")];
    const idx = btns.findIndex((b) => parseInt(b.dataset.months, 10) === months);
    if (idx >= 0) horizonGooey?.go(idx, true);
  };

  const initIdx = findNearestIdx(12);
  const horizonGooey = initGooeyNav(horizonGroup, {
    initialActiveIndex: 1,
    onChange: (_idx, btn) => {
      const months = parseInt(btn.dataset.months, 10);
      const idx = findNearestIdx(months);
      if (curve[idx]) updateTriremeSplit(paradoxStage, curve[idx]);
    },
  });

  if (curve[initIdx]) updateTriremeSplit(paradoxStage, curve[initIdx]);

  // Lazy-render each drilldown only when opened, with WAI-ARIA Accordion choreography
  const drillMap = {
    "drill-survival": (body) => renderSurvivalTab(body, indexData),
    "drill-ecosystems": (body) => renderEcosystemsTab(body, telemetryData),
    "drill-ai": (body) => renderAiTab(body, telemetryData),
    "drill-retention": (body) => renderRetentionTab(body, telemetryData),
  };
  initAccordionGroup(root, ".obs-drilldown", {
    multiple: true,
    onFirstOpen: (body, el) => drillMap[el.id]?.(body),
  });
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
        <h3 class="obs-card-title" id="survival-story-title">Tests outlast production source — but how much longer?</h3>
        <p class="obs-card-sub" id="survival-story-sub">Question: Which file category survives longest? Share of lines still standing over 120 months.</p>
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
    const titleEl = container.querySelector("#survival-story-title");
    const subEl = container.querySelector("#survival-story-sub");
    if (group === "category") {
      const src = seriesList.find((s) => s.label === "Source")?.halfLife;
      const tst = seriesList.find((s) => s.label === "Tests")?.halfLife;
      titleEl.textContent = src && tst
        ? `Tests hold a ${tst.toFixed(1)}m half-life vs. ${src.toFixed(1)}m for production source`
        : "Tests outlast production source across 120 months";
      subEl.textContent = "Question: Which file category survives longest? Share of original lines still standing by month.";
    } else if (group === "era") {
      const pre = seriesList[0]?.halfLife;
      const ai = seriesList[1]?.halfLife;
      titleEl.textContent = pre && ai
        ? `Pre-LLM code holds a ${pre.toFixed(1)}m half-life vs. ${ai.toFixed(1)}m in AI-era repos`
        : "Pre-LLM vs. AI-era code survival over time";
      subEl.textContent = "Question: Does code written after 2023 churn faster than 2019–2022 code?";
    } else if (group === "language") {
      const top = [...seriesList].filter((s) => s.halfLife != null).sort((a, b) => b.halfLife - a.halfLife);
      titleEl.textContent = top.length >= 2
        ? `${top[0].label} (${top[0].halfLife.toFixed(1)}m) ages slowest among top languages`
        : "How 10-year survival differs across top languages";
      subEl.textContent = "Question: Which programming languages retain original lines longest?";
    } else {
      titleEl.textContent = "Mass rewrites shift the curve slightly — the decay shape holds";
      subEl.textContent = "Question: How much does excluding bulk-rewrite months change overall survival?";
    }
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
        yLabel: "Surviving lines (%)",
        yFormat: (v) => `${Math.round(v * 100)}%`,
        yDomain: [0, 1],
        maxX: 120,
        refY: 0.5,
        refLabel: "50% half-life",
        endLabels: true,
        endFormat: (v) => `${Math.round(v * 100)}%`,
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
  const W = 840;
  const H = 340;
  const m = { top: 24, right: opts.endLabels ? 128 : 28, bottom: 48, left: opts.yLabel ? 68 : 54 };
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
  const y = d3.scaleLinear().domain(opts.yDomain || [0, d3.max(allPts, (d) => d[opts.yKey]) * 1.14]).range([ih, 0]);

  addGrid(g, y, iw, { axis: "y", ticks: 5 });
  if (opts.refY != null) {
    const ry = y(opts.refY);
    g.append("line")
      .attr("x1", 0).attr("x2", iw).attr("y1", ry).attr("y2", ry)
      .attr("stroke", COLORS.frost).attr("stroke-width", 1).attr("stroke-dasharray", "4,4");
    if (opts.refLabel) {
      g.append("text")
        .attr("x", 6).attr("y", ry - 5).attr("fill", COLORS.frost)
        .style("font-family", "var(--font-mono)").style("font-size", "10px")
        .text(opts.refLabel);
    }
  }

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(8).tickPadding(10)).call(styleAxis);
  g.append("g").call(d3.axisLeft(y).ticks(5).tickPadding(10).tickFormat(opts.yFormat || ((d) => d))).call((ax) => styleAxis(ax, { hideDomain: true }));

  if (opts.xLabel) {
    g.append("text")
      .attr("x", iw / 2)
      .attr("y", ih + 40)
      .attr("text-anchor", "middle")
      .attr("fill", COLORS.frost)
      .style("font-size", "11px")
      .text(opts.xLabel);
  }
  if (opts.yLabel) {
    g.append("text")
      .attr("class", "swd-y-label")
      .attr("transform", "rotate(-90)")
      .attr("x", -ih / 2)
      .attr("y", -50)
      .attr("text-anchor", "middle")
      .attr("fill", COLORS.frost)
      .style("font-size", "11px")
      .text(opts.yLabel);
  }

  const cursorLine = g.append("line")
    .attr("y1", 0).attr("y2", ih)
    .attr("stroke", "rgba(26, 22, 18, 0.2)").attr("stroke-dasharray", "3,3")
    .style("opacity", 0).style("pointer-events", "none");

  const line = d3.line().x((d) => x(d[opts.xKey])).y((d) => y(d[opts.yKey])).curve(d3.curveMonotoneX);
  const area = d3.area().x((d) => x(d[opts.xKey])).y0(ih).y1((d) => y(d[opts.yKey])).curve(d3.curveMonotoneX);
  const endpoints = [];

  seriesList.forEach((s, idx) => {
    const pts = s.data.filter((d) => opts.maxX == null || d[opts.xKey] <= opts.maxX);
    if (!pts.length) return;
    if (opts.areaFill && idx < 2) {
      g.append("path").datum(pts).attr("fill", s.color).attr("fill-opacity", 0.07).attr("d", area);
    }
    g.append("path").datum(pts).attr("fill", "none").attr("stroke", s.color).attr("stroke-width", 2.25).attr("d", line);
    const last = pts[pts.length - 1];
    endpoints.push({ x: x(last[opts.xKey]), y: y(last[opts.yKey]), val: last[opts.yKey], label: s.label.split(" ")[0], color: s.color });
    g.selectAll(null)
      .data(pts.filter((_, i) => i % Math.max(1, Math.floor(pts.length / 22)) === 0))
      .enter()
      .append("circle")
      .attr("cx", (d) => x(d[opts.xKey]))
      .attr("cy", (d) => y(d[opts.yKey]))
      .attr("r", 3.5)
      .attr("fill", s.color)
      .attr("stroke", COLORS.surface)
      .attr("stroke-width", 1.2)
      .style("cursor", "crosshair")
      .on("mousemove", (event, d) => {
        const cx = x(d[opts.xKey]);
        cursorLine.attr("x1", cx).attr("x2", cx).style("opacity", 1);
        showTip(event, opts.tooltipHtml(d, s));
      })
      .on("mouseleave", () => {
        cursorLine.style("opacity", 0);
        hideTip();
      });
  });

  if (opts.endLabels && endpoints.length) {
    endpoints.sort((a, b) => a.y - b.y);
    for (let i = 1; i < endpoints.length; i++) {
      if (endpoints[i].y - endpoints[i - 1].y < 14) endpoints[i].y = endpoints[i - 1].y + 14;
    }
    endpoints.forEach((ep) => {
      const txt = opts.endFormat ? `${ep.label} ${opts.endFormat(ep.val)}` : ep.label;
      g.append("text")
        .attr("class", "swd-val-label")
        .attr("x", ep.x + 8)
        .attr("y", Math.min(ih - 2, Math.max(10, ep.y)) + 4)
        .attr("fill", ep.color)
        .style("font-family", "var(--font-mono)")
        .style("font-size", "10.5px")
        .style("font-weight", "600")
        .text(txt);
    });
  }
}

/* ---------------- DRILLDOWN 2: ECOSYSTEMS & MIGRATIONS ---------------- */
function renderEcosystemsTab(container, telemetry) {
  container.innerHTML = `
    <div class="obs-chart-stack">
      <div class="obs-card">
        <h3 class="obs-card-title" id="lang-shifts-title">Language Share Shifts (${telemetry.window?.prev_label || "2025"} → ${telemetry.window?.curr_label || "2026"})</h3>
        <p class="obs-card-sub">Question: Which languages gained or lost share of total lines (percentage points)?</p>
        <div id="lang-shifts-chart"></div>
        <div id="lang-shifts-callout"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title" id="dep-bloat-title">External Packages per Ship</h3>
        <p class="obs-card-sub">Question: Are modern ships pulling in more direct dependencies? (2010–2026)</p>
        <div class="obs-chart-legend">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>Median packages</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>Mean packages</span>
        </div>
        <div id="dep-bloat-chart"></div>
      </div>

      <div class="obs-card">
        <div class="obs-card-head">
          <div>
            <h3 class="obs-card-title" id="migrations-title">Tooling Migrations</h3>
            <p class="obs-card-sub">Question: Which packages are winning or losing adoption over time?</p>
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
    </div>

    <div class="obs-grid-2 obs-ledger">
      <div>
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

      <div>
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

  const shifts = telemetry.language_shifts || [];
  const topGain = [...shifts].sort((a, b) => b.delta_pp - a.delta_pp)[0];
  const topLoss = [...shifts].sort((a, b) => a.delta_pp - b.delta_pp)[0];
  if (topGain && topLoss) {
    container.querySelector("#lang-shifts-title").textContent =
      `${topGain.language} gained (${topGain.delta_pp > 0 ? "+" : ""}${topGain.delta_pp} pp) while ${topLoss.language} declined`;
  }
  drawLanguageShifts(
    container.querySelector("#lang-shifts-chart"),
    container.querySelector("#lang-shifts-callout"),
    shifts
  );

  const bloat = telemetry.dependency_bloat || [];
  if (bloat.length >= 2) {
    container.querySelector("#dep-bloat-title").textContent =
      `Dependencies grew from ${bloat[0].median_pkgs} to ${bloat[bloat.length - 1].median_pkgs} median packages per ship`;
  }
  drawMultiLineChart(
    container.querySelector("#dep-bloat-chart"),
    [
      { label: "Median", color: COLORS.seafoam, data: bloat.map((d) => ({ x: d.snap_year, y: d.median_pkgs, ...d })) },
      { label: "Mean", color: COLORS.nebula, data: bloat.map((d) => ({ x: d.snap_year, y: d.mean_pkgs, ...d })) },
    ],
    {
      xKey: "x",
      yKey: "y",
      xLabel: "Snapshot year",
      yLabel: "Direct dependencies",
      yDomain: [0, (window.d3.max(bloat, (d) => d.mean_pkgs) || 100) * 1.15],
      areaFill: true,
      endLabels: true,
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
    if (topKeys.length) {
      container.querySelector("#migrations-title").textContent =
        `${topKeys[0]} leads adoption in ${activeEco.toUpperCase()} (${(latest[topKeys[0]] || 0).toLocaleString()} repos)`;
    }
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
      yLabel: "Repositories",
      endLabels: true,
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

  const W = 840;
  const H = 370;
  const m = { top: 14, right: 28, bottom: 20, left: 112 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const maxAbs = d3.max(top, (d) => Math.abs(d.delta_pp)) || 5;
  const x = d3.scaleLinear().domain([-maxAbs * 1.34, maxAbs * 1.34]).range([0, iw]);
  const y = d3.scaleBand().domain(top.map((d) => d.language)).range([ih, 0]).padding(0.32);

  addGrid(g, x, ih, { axis: "x", ticks: 5 });
  g.append("g").call(d3.axisLeft(y)).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("line").attr("x1", x(0)).attr("x2", x(0)).attr("y1", 0).attr("y2", ih).attr("stroke", COLORS.frost).attr("stroke-width", 1);

  g.selectAll("rect")
    .data(top)
    .enter()
    .append("rect")
    .attr("x", (d) => (d.delta_pp >= 0 ? x(0) : x(d.delta_pp)))
    .attr("y", (d) => y(d.language))
    .attr("width", (d) => Math.abs(x(d.delta_pp) - x(0)))
    .attr("height", y.bandwidth())
    .attr("rx", 2)
    .attr("fill", (d) => (d.delta_pp >= 0 ? COLORS.nebula : COLORS.seafoam))
    .on("mousemove", (event, d) =>
      showTip(event, `<strong>${d.language}</strong><br>${d.share_prev}% → ${d.share_curr}%<br>Delta: ${d.delta_pp > 0 ? "+" : ""}${d.delta_pp} pp`)
    )
    .on("mouseleave", hideTip);

  g.selectAll("text.swd-val-label")
    .data(top)
    .enter()
    .append("text")
    .attr("class", "swd-val-label")
    .attr("x", (d) => x(d.delta_pp) + (d.delta_pp >= 0 ? 6 : -6))
    .attr("y", (d) => y(d.language) + y.bandwidth() / 2 + 3.5)
    .attr("text-anchor", (d) => (d.delta_pp >= 0 ? "start" : "end"))
    .attr("fill", (d) => (d.delta_pp >= 0 ? COLORS.nebula : COLORS.seafoam))
    .style("font-family", "var(--font-mono)")
    .style("font-size", "10.5px")
    .style("font-weight", "600")
    .text((d) => `${d.delta_pp > 0 ? "+" : ""}${d.delta_pp.toFixed(2)} pp`);
}

/* ---------------- DRILLDOWN 3: AI & BOT TELEMETRY ---------------- */
function renderAiTab(container, telemetry) {
  const ai = telemetry.ai_telemetry || {};
  const agents = ai.agents_share || [];
  const topAgent = [...agents].sort((a, b) => b.share_pct - a.share_pct)[0];
  const surgeRows = (ai.monthly_surge || []).map((d, i) => ({ ...d, idx: i }));
  const peakCo = surgeRows.reduce((m, d) => Math.max(m, d.coauthor_pct || 0), 0);
  container.innerHTML = `
    <div class="obs-chart-stack">
      <div class="obs-card">
        <h3 class="obs-card-title">AI co-authored commits reached ${peakCo.toFixed(1)}% at peak</h3>
        <p class="obs-card-sub">Question: How fast did explicit AI co-authoring and autonomous bots grow? (2025–2026)</p>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>AI co-authored</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>Autonomous AI bots</span>
        </div>
        <div id="ai-surge-chart"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">Bot commits averaged ${telemetry.bot_share_avg?.curr_avg ?? "--"}% in ${telemetry.window?.curr_label || "2026"} vs. ${telemetry.bot_share_avg?.prev_avg ?? "--"}%</h3>
        <p class="obs-card-sub">Question: How much monthly commit volume comes from automated bots?</p>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.frost}"></span>${telemetry.window?.prev_label || "2025"}</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>${telemetry.window?.curr_label || "2026"}</span>
        </div>
        <div id="bot-share-chart"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">${topAgent ? `${topAgent.agent} leads explicit AI attribution (${topAgent.share_pct}%)` : "Observable AI Agent Share"}</h3>
        <p class="obs-card-sub">Question: Which AI agents appear most often in commit trailers? (Excludes silent autocomplete)</p>
        <div id="ai-agents-chart" style="margin-top:12px"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">2023–2026 repos carry higher AI share across languages</h3>
        <p class="obs-card-sub">Question: How does AI commit share differ between Pre-2018 and 2023–2026 codebases?</p>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>Pre-2018</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>2023–2026</span>
        </div>
        <div id="ai-lang-era-chart"></div>
      </div>
    </div>

    <div class="obs-ledger">
      <h3 class="obs-card-title">Commit Hygiene by AI Tier</h3>
      <p class="obs-card-sub">Question: Do high-AI tiers show different burst, conventional, weekend, or revert patterns?</p>
      <div id="ai-hygiene-grid" class="obs-grid-2" style="margin-top:12px"></div>
    </div>
  `;

  const botRows = (telemetry.bot_share_monthly || []).map((d, i) => ({ ...d, idx: i }));
  drawMultiLineChart(
    container.querySelector("#bot-share-chart"),
    [
      { label: telemetry.window?.prev_label || "2025", color: COLORS.frost, data: botRows.map((d) => ({ x: d.idx, y: d.prev_pct, ...d })) },
      { label: telemetry.window?.curr_label || "2026", color: COLORS.seafoam, data: botRows.map((d) => ({ x: d.idx, y: d.curr_pct, ...d })) },
    ],
    { xKey: "x", yKey: "y", xLabel: "Month index (Dec → Nov)", yLabel: "Bot commit share (%)", yFormat: (v) => `${v}%`, areaFill: true, endLabels: true, endFormat: (v) => `${v}%`, tooltipHtml: (pt, s) => `<strong>${s.label} · ${pt.month}</strong><br>Bot share: ${pt.y}%` }
  );

  drawMultiLineChart(
    container.querySelector("#ai-surge-chart"),
    [
      { label: "AI co-authored", color: COLORS.ember, data: surgeRows.map((d) => ({ x: d.idx, y: d.coauthor_pct, ...d })) },
      { label: "Autonomous bots", color: COLORS.nebula, data: surgeRows.map((d) => ({ x: d.idx, y: d.autonomous_bot_pct, ...d })) },
    ],
    { xKey: "x", yKey: "y", xLabel: "Months (2025-01 → 2026-12)", yLabel: "AI commit share (%)", yFormat: (v) => `${v}%`, areaFill: true, endLabels: true, endFormat: (v) => `${v}%`, tooltipHtml: (pt, s) => `<strong>${s.label} (${pt.month})</strong><br>Share: ${pt.y}%` }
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
  const W = 840;
  const H = 290;
  const m = { top: 12, right: 64, bottom: 18, left: 124 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const x = d3.scaleLinear().domain([0, (d3.max(rows, (d) => d.share_pct) || 100) * 1.24]).range([0, iw]);
  const y = d3.scaleBand().domain(rows.map((d) => d.agent)).range([ih, 0]).padding(0.32);
  const barColor = (i) => (i === rows.length - 1 ? COLORS.nebula : i === rows.length - 2 ? COLORS.seafoam : COLORS.mutedBar);

  addGrid(g, x, ih, { axis: "x", ticks: 4 });
  g.append("g").call(d3.axisLeft(y)).call((ax) => styleAxis(ax, { hideDomain: true }));

  g.selectAll("rect")
    .data(rows)
    .enter()
    .append("rect")
    .attr("x", 0)
    .attr("y", (d) => y(d.agent))
    .attr("width", (d) => x(d.share_pct))
    .attr("height", y.bandwidth())
    .attr("rx", 2)
    .attr("fill", (_, i) => barColor(i))
    .on("mousemove", (event, d) => showTip(event, `<strong>${d.agent}</strong><br>${d.share_pct}% (${d.commits.toLocaleString()} commits)`))
    .on("mouseleave", hideTip);

  g.selectAll("text.swd-val-label")
    .data(rows)
    .enter()
    .append("text")
    .attr("class", "swd-val-label")
    .attr("x", (d) => x(d.share_pct) + 6)
    .attr("y", (d) => y(d.agent) + y.bandwidth() / 2 + 3.5)
    .attr("fill", (_, i) => (i >= rows.length - 2 ? barColor(i) : COLORS.mist))
    .style("font-family", "var(--font-mono)")
    .style("font-size", "10.5px")
    .style("font-weight", "600")
    .text((d) => `${d.share_pct}%`);
}

function drawDumbbell(container, rows) {
  const d3 = window.d3;
  const W = 840;
  const H = 310;
  const m = { top: 14, right: 48, bottom: 34, left: 112 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const maxVal = d3.max(rows, (d) => Math.max(d.pre_2018_pct, d.ai_era_pct)) || 20;
  const x = d3.scaleLinear().domain([0, maxVal * 1.2]).range([0, iw]);
  const y = d3.scaleBand().domain(rows.map((d) => d.language)).range([ih, 0]).padding(0.36);

  addGrid(g, x, ih, { axis: "x", ticks: 5 });
  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickFormat((v) => `${v}%`)).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("g").call(d3.axisLeft(y)).call((ax) => styleAxis(ax, { hideDomain: true }));

  rows.forEach((d) => {
    const cy = y(d.language) + y.bandwidth() / 2;
    g.append("line").attr("x1", x(d.pre_2018_pct)).attr("x2", x(d.ai_era_pct)).attr("y1", cy).attr("y2", cy).attr("stroke", COLORS.mutedBar).attr("stroke-width", 2.2);
    g.append("circle").attr("cx", x(d.pre_2018_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.ember)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>Pre-2018: ${d.pre_2018_pct}%`))
      .on("mouseleave", hideTip);
    g.append("circle").attr("cx", x(d.ai_era_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.nebula)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>2023–2026: ${d.ai_era_pct}%`))
      .on("mouseleave", hideTip);
    g.append("text")
      .attr("class", "swd-val-label")
      .attr("x", x(Math.max(d.pre_2018_pct, d.ai_era_pct)) + 8)
      .attr("y", cy + 3.5)
      .attr("fill", COLORS.nebula)
      .style("font-family", "var(--font-mono)")
      .style("font-size", "10px")
      .text(`${d.ai_era_pct}%`);
  });
}

function drawSimpleBar(container, rows, key, label) {
  const d3 = window.d3;
  const W = 400;
  const H = 190;
  const m = { top: 18, right: 16, bottom: 32, left: 44 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const x = d3.scaleBand().domain(rows.map((d) => d.tier)).range([0, iw]).padding(0.36);
  const maxY = d3.max(rows, (d) => d[key]) || 10;
  const y = d3.scaleLinear().domain([0, maxY * 1.24]).range([ih, 0]);

  addGrid(g, y, iw, { axis: "y", ticks: 4 });
  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x)).call(styleAxis);
  g.append("g").call(d3.axisLeft(y).ticks(4).tickFormat((v) => `${v}%`)).call((ax) => styleAxis(ax, { hideDomain: true }));

  g.selectAll("rect")
    .data(rows)
    .enter()
    .append("rect")
    .attr("x", (d) => x(d.tier))
    .attr("y", (d) => y(d[key]))
    .attr("width", x.bandwidth())
    .attr("height", (d) => ih - y(d[key]))
    .attr("rx", 2)
    .attr("fill", (d) => (d[key] === maxY ? COLORS.nebula : COLORS.mutedBar))
    .on("mousemove", (e, d) => showTip(e, `<strong>${d.tier}</strong><br>${label}: ${d[key]}%`))
    .on("mouseleave", hideTip);

  g.selectAll("text.swd-val-label")
    .data(rows)
    .enter()
    .append("text")
    .attr("class", "swd-val-label")
    .attr("x", (d) => x(d.tier) + x.bandwidth() / 2)
    .attr("y", (d) => y(d[key]) - 5)
    .attr("text-anchor", "middle")
    .attr("fill", (d) => (d[key] === maxY ? COLORS.nebula : COLORS.mist))
    .style("font-family", "var(--font-mono)")
    .style("font-size", "10px")
    .style("font-weight", "600")
    .text((d) => `${d[key]}%`);
}

/* ---------------- DRILLDOWN 4: RETENTION BY SIZE ---------------- */
function renderRetentionTab(container, telemetry) {
  const rows = telemetry.retention_by_size || [];
  container.innerHTML = `
    <div class="obs-card">
      <h3 class="obs-card-title">1-year retention across repository size tiers</h3>
      <p class="obs-card-sub">Question: Does codebase size change how long original code survives? (${telemetry.window?.prev_label || "2025"} vs. ${telemetry.window?.curr_label || "2026"})</p>
      <div id="retention-slope-chart"></div>
    </div>
  `;

  const d3 = window.d3;
  const W = 760;
  const H = 330;
  const m = { top: 32, right: 175, bottom: 28, left: 175 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container.querySelector("#retention-slope-chart"), W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const vals = rows.flatMap((d) => [d.prev_pct, d.curr_pct]);
  const y = d3.scaleLinear().domain([(d3.min(vals) || 70) - 3, (d3.max(vals) || 95) + 3]).range([ih, 0]);

  addGrid(g, y, iw, { axis: "y", ticks: 5 });
  g.append("text").attr("x", 0).attr("y", -12).attr("fill", COLORS.mist).style("font-family", "var(--font-mono)").style("font-size", "11px").text(telemetry.window?.prev_label || "2025");
  g.append("text").attr("x", iw).attr("y", -12).attr("text-anchor", "end").attr("fill", COLORS.nebula).style("font-family", "var(--font-mono)").style("font-size", "11px").text(telemetry.window?.curr_label || "2026");

  rows.forEach((d, idx) => {
    const color = idx === 0 ? COLORS.seafoam : idx === rows.length - 1 ? COLORS.nebula : COLORS.ember;
    g.append("line").attr("x1", 0).attr("x2", iw).attr("y1", y(d.prev_pct)).attr("y2", y(d.curr_pct)).attr("stroke", color).attr("stroke-width", 2.2);
    g.append("circle").attr("cx", 0).attr("cy", y(d.prev_pct)).attr("r", 4.5).attr("fill", color);
    g.append("circle").attr("cx", iw).attr("cy", y(d.curr_pct)).attr("r", 4.5).attr("fill", color);
    g.append("text").attr("x", -12).attr("y", y(d.prev_pct) + 4).attr("text-anchor", "end").attr("fill", COLORS.mist).style("font-family", "var(--font-mono)").style("font-size", "11px").text(`${d.tier.split(" ")[0]} (${d.prev_pct}%)`);
    g.append("text").attr("class", "swd-val-label").attr("x", iw + 12).attr("y", y(d.curr_pct) + 4).attr("fill", color).style("font-family", "var(--font-mono)").style("font-size", "11px").style("font-weight", "600").text(`${d.curr_pct}% (n=${d.curr_repos})`);
  });
}
