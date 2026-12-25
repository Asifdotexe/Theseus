/**
 * global.js - The Paradox (#global): focal plank-replacement visual,
 * unboxed typographic answers, and progressive drill-downs.
 */

import { fetchLanguages } from "./api.js";
import { THEME as COLORS, SERIES_PALETTE } from "./theme.js";
import { attachRubberSegment, initAccordionGroup, initGooeyNav } from "./ui.js";
import { animateContent, animateCountUp, applyBlurText, attachMagnet, attachSpotlight, staggerReveal } from "./reactbits.js";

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

function preventAxisCollisions(g, minGap = 10) {
  const ticks = g.selectAll(".tick").nodes();
  if (ticks.length < 2) return;

  const parsed = ticks.map((node) => {
    const tf = node.getAttribute("transform") || "";
    const m = /translate\(\s*([-\d.]+)(?:[,\s]+([-\d.]+))?\s*\)/.exec(tf);
    const x = m ? parseFloat(m[1]) : 0;
    const y = m && m[2] != null ? parseFloat(m[2]) : 0;
    const textEl = node.querySelector("text");
    const len = textEl ? (textEl.textContent || "").length : 0;
    let w = len * 8;
    try {
      if (textEl && textEl.getComputedTextLength) w = Math.max(w, textEl.getComputedTextLength());
    } catch (_) {}
    return { node, x, y, w };
  });

  const isHorizontal = parsed.every((p) => Math.abs(p.y - parsed[0].y) < 1);
  if (isHorizontal) {
    parsed.sort((a, b) => a.x - b.x);
    let lastRight = -Infinity;
    parsed.forEach((p) => {
      const left = p.x - p.w / 2;
      if (left < lastRight + minGap) {
        p.node.style.display = "none";
      } else {
        p.node.style.display = "";
        lastRight = p.x + p.w / 2;
      }
    });
  } else {
    parsed.sort((a, b) => a.y - b.y);
    let lastBottom = -Infinity;
    const h = 14;
    parsed.forEach((p) => {
      const top = p.y - h / 2;
      if (top < lastBottom + 4) {
        p.node.style.display = "none";
      } else {
        p.node.style.display = "";
        lastBottom = p.y + h / 2;
      }
    });
  }
}

function styleAxis(g, { hideDomain = false } = {}) {
  g.selectAll("text")
    .attr("fill", COLORS.mist)
    .style("font-family", "var(--font-mono)")
    .style("font-size", "13px");
  g.selectAll("line").remove();
  const dom = g.selectAll("path.domain");
  if (hideDomain) dom.remove();
  else dom.attr("stroke", COLORS.axisLine);
  preventAxisCollisions(g);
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
    .attr("stroke", COLORS.gridLine)
    .attr("stroke-dasharray", "2,3");
  return grid;
}

function renderChapterFooter(prev, next) {
  return `
    <nav class="chapter-nav" aria-label="Chapter progression">
      ${prev ? `<a href="${prev.href}" class="chapter-nav-link prev" data-nav>← ${prev.label}</a>` : `<span></span>`}
      ${next ? `<a href="${next.href}" class="chapter-nav-link next" data-nav>${next.label} →</a>` : `<span></span>`}
    </nav>
  `;
}

export function renderGlobalObservatory(root, indexData, telemetryData, chapter = "global") {
  if (chapter === "survival") {
    root.innerHTML = `
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Α</span>Chapter I · Survival</div>
        <h1>Which parts of a codebase survive longest?</h1>
        <p>Compare file categories, Pre-LLM vs. AI-era cohorts, and top programming languages over 120 months.</p>
      </header>
      <div id="chapter-stage"></div>
      ${renderChapterFooter({ href: "#/global", label: "The Paradox" }, { href: "#/ecosystems", label: "Chapter II: Ecosystems" })}
    `;
    renderSurvivalTab(root.querySelector("#chapter-stage"), indexData);
    applyBlurText(root.querySelector("h1"));
    attachMagnet(root);
    return;
  }

  if (chapter === "ecosystems") {
    root.innerHTML = `
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Β</span>Chapter II · Ecosystems</div>
        <h1>How ecosystems and dependencies shift</h1>
        <p>Language share gains and losses, direct dependency growth, and head-to-head tooling migrations.</p>
      </header>
      <div id="chapter-stage"></div>
      ${renderChapterFooter({ href: "#/survival", label: "Chapter I: Survival" }, { href: "#/ai", label: "Chapter III: Bots & AI" })}
    `;
    renderEcosystemsTab(root.querySelector("#chapter-stage"), telemetryData);
    applyBlurText(root.querySelector("h1"));
    attachSpotlight(root);
    attachMagnet(root);
    return;
  }

  if (chapter === "ai") {
    root.innerHTML = `
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Γ</span>Chapter III · Bots &amp; AI</div>
        <h1>Bots and AI coding agents in git history</h1>
        <p>Explicit AI co-authoring, autonomous bot share, agent distribution, and commit hygiene across tiers.</p>
      </header>
      <div id="chapter-stage"></div>
      ${renderChapterFooter({ href: "#/ecosystems", label: "Chapter II: Ecosystems" }, { href: "#/retention", label: "Chapter IV: Size & Retention" })}
    `;
    renderAiTab(root.querySelector("#chapter-stage"), telemetryData);
    applyBlurText(root.querySelector("h1"));
    attachSpotlight(root);
    attachMagnet(root);
    return;
  }

  if (chapter === "retention") {
    root.innerHTML = `
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Δ</span>Chapter IV · Codebase Size</div>
        <h1>Does repository size change survival?</h1>
        <p>1-year source code retention across Small, Medium, Large, and Monorepo codebases.</p>
      </header>
      <div id="chapter-stage"></div>
      ${renderChapterFooter({ href: "#/ai", label: "Chapter III: Bots & AI" }, { href: "#/explore", label: "Browse all ships" })}
    `;
    renderRetentionTab(root.querySelector("#chapter-stage"), telemetryData);
    applyBlurText(root.querySelector("h1"));
    attachMagnet(root);
    return;
  }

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
  const rawTotal = indexData.corpus_summary?.total_repos;
  const totalLabel = rawTotal ? `${Number(rawTotal).toLocaleString()} ` : "";

  root.innerHTML = `
    <header class="obs-header">
      <div class="greek-epigraph">Πλοῖον Θησέως · Plutarch, Life of Theseus</div>
      <h1>If every line of code is replaced, is it still the same ship?</h1>
      <p>Plutarch asked if a ship with every plank replaced is still the same ship. We tracked ${totalLabel}open-source codebases month by month to see how long original lines last.</p>
    </header>

    <section class="paradox-stage" aria-label="Original timber vs replaced planks">
      <div class="paradox-stage-head">
        <div>
          <h2 class="obs-card-title">The paradox in planks</h2>
          <p class="obs-card-sub">Share of original source lines still standing vs. replaced over time</p>
        </div>
        <div class="horizon-tabs" id="paradox-horizon-toggle" role="group" aria-label="Time horizon">
          <button type="button" class="horizon-btn" data-months="6">6 months</button>
          <button type="button" class="horizon-btn active" data-months="12">1 year</button>
          <button type="button" class="horizon-btn" data-months="24">2 years</button>
          <button type="button" class="horizon-btn" data-months="60">5 years</button>
          <button type="button" class="horizon-btn" data-months="120">10 years</button>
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

    <section class="chapter-index" aria-label="Story chapters">
      <a href="#/survival" class="chapter-row" data-nav><span class="chapter-num">Α</span><span>Survival by file type, era &amp; language</span><span class="chapter-arrow">→</span></a>
      <a href="#/ecosystems" class="chapter-row" data-nav><span class="chapter-num">Β</span><span>How ecosystems &amp; packages shift</span><span class="chapter-arrow">→</span></a>
      <a href="#/ai" class="chapter-row" data-nav><span class="chapter-num">Γ</span><span>Bots &amp; AI coding agents</span><span class="chapter-arrow">→</span></a>
      <a href="#/retention" class="chapter-row" data-nav><span class="chapter-num">Δ</span><span>Does repository size change survival?</span><span class="chapter-arrow">→</span></a>
    </section>
    ${renderChapterFooter({ href: "#/explore", label: "Browse all ships" }, { href: "#/survival", label: "Begin Chapter I: Survival" })}
  `;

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

  const initIdx = findNearestIdx(12);
  initGooeyNav(horizonGroup, {
    initialActiveIndex: 1,
    onChange: (_idx, btn) => {
      const months = parseInt(btn.dataset.months, 10);
      const idx = findNearestIdx(months);
      if (curve[idx]) updateTriremeSplit(paradoxStage, curve[idx]);
    },
  });

  if (curve[initIdx]) updateTriremeSplit(paradoxStage, curve[initIdx]);

  applyBlurText(root.querySelector("h1"));
  if (overall.survival_12m != null) {
    animateCountUp(root.querySelector(".paradox-figure-lead .paradox-val"), overall.survival_12m * 100, { decimals: 1, suffix: "%" });
  }
  if (overall.half_life_months != null) {
    animateCountUp(root.querySelectorAll(".paradox-figure .paradox-val")[1], overall.half_life_months, { decimals: 1, suffix: " mo" });
  }
  staggerReveal(root, ".chapter-row");
  attachSpotlight(root, ".chapter-row");
  attachMagnet(root);
}

/**
 * Single long-scroll stitched observatory: Paradox + Chapters I–IV in sequence
 * with GSAP ScrollTrigger AnimatedContent reveals.
 */
export function renderStitchedObservatory(root, indexData, telemetryData) {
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
  const rawTotal = indexData.corpus_summary?.total_repos;
  const totalLabel = rawTotal ? `${Number(rawTotal).toLocaleString()} ` : "";

  root.innerHTML = `
    <section id="sec-paradox" class="stitched-section stitched-section--first" aria-label="The Paradox">
      <header class="obs-header">
        <div class="greek-epigraph">Πλοῖον Θησέως · Plutarch, Life of Theseus</div>
        <h1>If every line of code is replaced, is it still the same ship?</h1>
        <p>Plutarch asked if a ship with every plank replaced is still the same ship. We tracked ${totalLabel}open-source codebases month by month to see how long original lines last.</p>
      </header>

      <section class="paradox-stage" aria-label="Original timber vs replaced planks">
        <div class="paradox-stage-head">
          <div>
            <h2 class="obs-card-title">The paradox in planks</h2>
            <p class="obs-card-sub">Share of original source lines still standing vs. replaced over time</p>
          </div>
          <div class="horizon-tabs" id="paradox-horizon-toggle" role="group" aria-label="Time horizon">
            <button type="button" class="horizon-btn" data-months="6">6 months</button>
            <button type="button" class="horizon-btn active" data-months="12">1 year</button>
            <button type="button" class="horizon-btn" data-months="24">2 years</button>
            <button type="button" class="horizon-btn" data-months="60">5 years</button>
            <button type="button" class="horizon-btn" data-months="120">10 years</button>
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
    </section>

    <section id="sec-survival" class="stitched-section" aria-label="Chapter I · Survival">
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Α</span>Chapter I · Survival</div>
        <h2>Which parts of a codebase survive longest?</h2>
        <p>Compare file categories, Pre-LLM vs. AI-era cohorts, and top programming languages over 120 months.</p>
      </header>
      <div id="stage-survival"></div>
    </section>

    <section id="sec-ecosystems" class="stitched-section" aria-label="Chapter II · Ecosystems">
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Β</span>Chapter II · Ecosystems</div>
        <h2>How ecosystems and dependencies shift</h2>
        <p>Language share gains and losses, direct dependency growth, and head-to-head tooling migrations.</p>
      </header>
      <div id="stage-ecosystems"></div>
    </section>

    <section id="sec-ai" class="stitched-section" aria-label="Chapter III · Bots & AI">
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Γ</span>Chapter III · Bots &amp; AI</div>
        <h2>Bots and AI coding agents in git history</h2>
        <p>Explicit AI co-authoring, autonomous bot share, agent distribution, and commit hygiene across tiers.</p>
      </header>
      <div id="stage-ai"></div>
    </section>

    <section id="sec-retention" class="stitched-section" aria-label="Chapter IV · Codebase Size">
      <header class="obs-header">
        <div class="greek-epigraph"><span class="chapter-num">Δ</span>Chapter IV · Codebase Size</div>
        <h2>Does repository size change survival?</h2>
        <p>1-year source code retention across Small, Medium, Large, and Monorepo codebases.</p>
      </header>
      <div id="stage-retention"></div>
    </section>
  `;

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
  const initIdx = findNearestIdx(12);
  initGooeyNav(horizonGroup, {
    initialActiveIndex: 1,
    onChange: (_idx, btn) => {
      const months = parseInt(btn.dataset.months, 10);
      const idx = findNearestIdx(months);
      if (curve[idx]) updateTriremeSplit(paradoxStage, curve[idx]);
    },
  });
  if (curve[initIdx]) updateTriremeSplit(paradoxStage, curve[initIdx]);

  applyBlurText(root.querySelector("#sec-paradox h1"));
  if (overall.survival_12m != null) {
    animateCountUp(root.querySelector(".paradox-figure-lead .paradox-val"), overall.survival_12m * 100, { decimals: 1, suffix: "%" });
  }
  if (overall.half_life_months != null) {
    animateCountUp(root.querySelectorAll(".paradox-figure .paradox-val")[1], overall.half_life_months, { decimals: 1, suffix: " mo" });
  }

  renderSurvivalTab(root.querySelector("#stage-survival"), indexData);
  renderEcosystemsTab(root.querySelector("#stage-ecosystems"), telemetryData);
  renderAiTab(root.querySelector("#stage-ai"), telemetryData);
  renderRetentionTab(root.querySelector("#stage-retention"), telemetryData);

  ["#sec-survival", "#sec-ecosystems", "#sec-ai", "#sec-retention"].forEach((sel) => {
    animateContent(root.querySelector(sel), {
      distance: 48,
      duration: 0.75,
      ease: "power3.out",
      threshold: 0.08,
    });
  });

  attachSpotlight(root);
  attachMagnet(root);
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
    <div class="obs-card">
      <div class="obs-card-head">
        <div>
          <h3 class="obs-card-title" id="survival-story-title">Tests outlast production source, but by how much?</h3>
          <p class="obs-card-sub" id="survival-story-sub">Which file category survives longest? Share of lines still standing over 120 months.</p>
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
    const titleEl = container.querySelector("#survival-story-title");
    const subEl = container.querySelector("#survival-story-sub");
    if (group === "category") {
      const src = seriesList.find((s) => s.label === "Source")?.halfLife;
      const tst = seriesList.find((s) => s.label === "Tests")?.halfLife;
      titleEl.textContent = src && tst
        ? `Tests hold a ${tst.toFixed(1)}m half-life vs. ${src.toFixed(1)}m for production source`
        : "Tests outlast production source across 120 months";
      subEl.textContent = "Which file category survives longest? Share of original lines still standing by month.";
    } else if (group === "era") {
      const prePts = seriesList[0]?.data || [];
      const aiPts = seriesList[1]?.data || [];
      const aiLast = aiPts[aiPts.length - 1];
      const preAtAi = aiLast ? prePts.find((p) => p.age_months === aiLast.age_months) : null;
      if (aiLast && preAtAi) {
        titleEl.textContent = aiLast.survival >= preAtAi.survival
          ? "AI-era code shows higher short-term retention than Pre-LLM cohorts"
          : "AI-era code turns over faster than Pre-LLM cohorts";
      } else {
        titleEl.textContent = "Pre-LLM vs. AI-era code survival over time";
      }
      subEl.textContent = "Surviving code (%) by cohort age; AI-era series stops at its maximum observed cohort age.";
    } else if (group === "language") {
      const top = [...seriesList].filter((s) => s.halfLife != null).sort((a, b) => b.halfLife - a.halfLife);
      titleEl.textContent = top.length >= 2
        ? `${top[0].label} (${top[0].halfLife.toFixed(1)}m) ages slowest among top languages`
        : "How 10-year survival differs across top languages";
      subEl.textContent = "Which programming languages retain original lines longest?";
    } else {
      titleEl.textContent = "Mass rewrites nudge the curve, yet the decay shape holds";
      subEl.textContent = "How much does excluding bulk-rewrite months change overall survival?";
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
        dynamicYLim: group === "era",
        cutoffLabel: group === "era" ? "AI-Era (2023–2026)" : null,
        focusLabel: group === "category" ? "Source" : null,
        endLabels: false,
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

function placeDirectLabels(endpoints, yMin, yMax, minGap = 14) {
  if (!endpoints.length) return [];
  const ordered = [...endpoints].sort((a, b) => a.y - b.y);
  const low = yMin + minGap * 0.35;
  const high = yMax - minGap * 0.35;
  const placed = [];
  for (const ep of ordered) {
    let yVal = Math.max(low, Math.min(high, ep.y));
    if (placed.length && yVal - placed[placed.length - 1] < minGap) {
      yVal = Math.min(high, placed[placed.length - 1] + minGap);
    }
    placed.push(yVal);
  }
  for (let i = placed.length - 2; i >= 0; i--) {
    if (placed[i + 1] - placed[i] < minGap) {
      placed[i] = Math.max(low, placed[i + 1] - minGap);
    }
  }
  return ordered.map((ep, idx) => ({ ...ep, placedY: placed[idx] }));
}

function drawMultiLineChart(container, seriesList, opts) {
  const d3 = window.d3;
  const W = 840;
  const H = 340;
  const m = { top: 24, right: opts.endLabels ? 168 : 28, bottom: 48, left: opts.yLabel ? 68 : 54 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const allPts = seriesList.flatMap((s) =>
    s.data.filter((d) => opts.maxX == null || d[opts.xKey] <= opts.maxX)
  );
  if (!allPts.length) {
    container.innerHTML = `<p class="obs-card-sub">No survival curve data is available for this selection.</p>`;
    return;
  }

  const minYVal = d3.min(allPts, (d) => d[opts.yKey]) ?? 0;
  const useZoomedY = Boolean(opts.dynamicYLim && minYVal >= 0.7);
  const yDomain = useZoomedY
    ? [0.68, 1.02]
    : opts.yDomain || [0, (d3.max(allPts, (d) => d[opts.yKey]) || 1) * 1.14];

  const x = d3.scaleLinear().domain(d3.extent(allPts, (d) => d[opts.xKey])).range([0, iw]);
  const y = d3.scaleLinear().domain(yDomain).range([ih, 0]);

  addGrid(g, y, iw, { axis: "y", ticks: useZoomedY ? 6 : 5 });
  if (opts.refY != null && !useZoomedY) {
    const ry = y(opts.refY);
    g.append("line")
      .attr("x1", 0).attr("x2", iw).attr("y1", ry).attr("y2", ry)
      .attr("stroke", COLORS.frost).attr("stroke-width", 1).attr("stroke-dasharray", "4,4");
    if (opts.refLabel) {
      g.append("text")
        .attr("x", 6).attr("y", ry - 5).attr("fill", COLORS.frost)
        .style("font-family", "var(--font-mono)").style("font-size", "13px")
        .text(opts.refLabel);
    }
  }
  if (useZoomedY) {
    g.append("text")
      .attr("x", 6).attr("y", ih - 8).attr("fill", COLORS.frost)
      .style("font-family", "var(--font-mono)").style("font-size", "13px")
      .text("Note: Y-axis starts at 70% to highlight divergence");
  }

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(8).tickPadding(10)).call(styleAxis);
  const yAxisGen = d3.axisLeft(y).tickPadding(10).tickFormat(opts.yFormat || ((d) => d));
  if (useZoomedY) yAxisGen.tickValues([0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 1.0]);
  else yAxisGen.ticks(5);
  g.append("g").call(yAxisGen).call((ax) => styleAxis(ax, { hideDomain: true }));

  if (opts.xLabel) {
    g.append("text")
      .attr("x", iw / 2)
      .attr("y", ih + 40)
      .attr("text-anchor", "middle")
      .attr("fill", COLORS.frost)
      .style("font-size", "13px")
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
      .style("font-size", "13px")
      .text(opts.yLabel);
  }

  const cursorLine = g.append("line")
    .attr("y1", 0).attr("y2", ih)
    .attr("stroke", "rgba(16, 27, 38, 0.2)").attr("stroke-dasharray", "3,3")
    .style("opacity", 0).style("pointer-events", "none");

  const line = d3.line().x((d) => x(d[opts.xKey])).y((d) => y(d[opts.yKey])).curve(d3.curveMonotoneX);
  const area = d3.area().x((d) => x(d[opts.xKey])).y0(ih).y1((d) => y(d[opts.yKey])).curve(d3.curveMonotoneX);
  const endpoints = [];

  const orderedSeries = opts.focusLabel
    ? [...seriesList.filter((s) => s.label !== opts.focusLabel), ...seriesList.filter((s) => s.label === opts.focusLabel)]
    : seriesList;

  orderedSeries.forEach((s, idx) => {
    const pts = s.data.filter((d) => opts.maxX == null || d[opts.xKey] <= opts.maxX);
    if (!pts.length) return;
    const isFocus = !opts.focusLabel || s.label === opts.focusLabel;
    const strokeColor = isFocus ? s.color : COLORS.mutedBar;
    const strokeWidth = opts.focusLabel ? (isFocus ? 2.6 : 1.6) : 2.25;
    if (opts.areaFill && idx < 2) {
      g.append("path").datum(pts).attr("fill", strokeColor).attr("fill-opacity", 0.07).attr("d", area);
    }
    g.append("path").datum(pts).attr("fill", "none").attr("stroke", strokeColor).attr("stroke-width", strokeWidth).attr("d", line);
    const last = pts[pts.length - 1];
    const isCutoff = opts.cutoffLabel && s.label === opts.cutoffLabel;
    if (isCutoff) {
      g.append("circle").attr("cx", x(last[opts.xKey])).attr("cy", y(last[opts.yKey])).attr("r", 4.5).attr("fill", strokeColor);
    }
    endpoints.push({
      x: x(last[opts.xKey]),
      y: y(last[opts.yKey]),
      val: last[opts.yKey],
      label: s.endLabel || s.label,
      subLabel: isCutoff ? `(max age: ${last[opts.xKey]} mo)` : null,
      color: isFocus ? s.color : COLORS.mist,
      bold: isFocus,
    });
    g.selectAll(null)
      .data(pts.filter((_, i) => i % Math.max(1, Math.floor(pts.length / 22)) === 0))
      .enter()
      .append("circle")
      .attr("cx", (d) => x(d[opts.xKey]))
      .attr("cy", (d) => y(d[opts.yKey]))
      .attr("r", 3.5)
      .attr("fill", strokeColor)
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

  if (opts.peakAnnotation) {
    const pk = opts.peakAnnotation;
    const px = x(pk.x);
    const py = y(pk.y);
    const tx = Math.max(16, px - 92);
    const ty = Math.max(18, py - 28);
    g.append("line")
      .attr("x1", tx + 42).attr("y1", ty + 14).attr("x2", px - 4).attr("y2", py - 4)
      .attr("stroke", COLORS.terracotta).attr("stroke-width", 1.2);
    g.append("text")
      .attr("x", tx).attr("y", ty)
      .attr("fill", COLORS.terracotta)
      .style("font-family", "var(--font-mono)").style("font-size", "13px").style("font-weight", "600")
      .text(pk.text);
  }

  if (opts.endLabels && endpoints.length) {
    const placed = placeDirectLabels(endpoints, 8, ih - 8, 16);
    placed.forEach((ep) => {
      const txt = opts.endFormat ? `${ep.label} (${opts.endFormat(ep.val)})` : ep.label;
      const textEl = g.append("text")
        .attr("class", "swd-val-label")
        .attr("x", ep.x + 8)
        .attr("y", ep.placedY + 4)
        .attr("fill", ep.color)
        .style("font-family", "var(--font-mono)")
        .style("font-size", "13px")
        .style("font-weight", ep.bold ? "600" : "400");
      textEl.append("tspan").text(txt);
      if (ep.subLabel) {
        textEl.append("tspan").attr("x", ep.x + 8).attr("dy", "13").style("font-size", "13px").style("font-weight", "400").text(ep.subLabel);
      }
    });
  }
}

/* ---------------- DRILLDOWN 2: ECOSYSTEMS & MIGRATIONS ---------------- */
function renderEcosystemsTab(container, telemetry) {
  container.innerHTML = `
    <div class="obs-chart-stack">
      <div class="obs-card">
        <h3 class="obs-card-title" id="lang-shifts-title">Language share shifts (${telemetry.window?.prev_label || "2025"} → ${telemetry.window?.curr_label || "2026"})</h3>
        <p class="obs-card-sub">Which languages gained or lost share of total lines (percentage points)?</p>
        <div id="lang-shifts-chart"></div>
        <div id="lang-shifts-callout"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title" id="dep-bloat-title">External packages per ship</h3>
        <p class="obs-card-sub">Are modern ships pulling in more direct dependencies? (2010–2026)</p>
        <div class="obs-chart-legend">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>Median packages</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>Mean packages</span>
        </div>
        <div id="dep-bloat-chart"></div>
      </div>

      <div class="obs-card">
        <div class="obs-card-head">
          <div>
            <h3 class="obs-card-title" id="migrations-title">Tooling migrations</h3>
            <p class="obs-card-sub">Which packages are winning or losing adoption over time?</p>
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
        <h3 class="obs-card-title">Most common packages</h3>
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
        <h3 class="obs-card-title">Fastest growing packages</h3>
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
      endLabels: false,
      tooltipHtml: (pt, s) => `<strong>${s.label} (${pt.snap_year})</strong><br>Median: ${pt.median_pkgs} pkgs<br>Mean: ${pt.mean_pkgs} pkgs`,
    }
  );

  let activeEco = "python";
  const MIGRATION_PANELS = {
    python: [
      { title: "DataFrames", entries: [["pandas", "pandas", "incumbent"], ["polars", "polars", "challenger"]] },
      { title: "Linters & Formatters", entries: [["flake8", "flake8", "incumbent"], ["black", "black", "incumbent2"], ["ruff", "ruff", "challenger"]] },
      { title: "HTTP Clients", entries: [["requests", "requests", "incumbent"], ["httpx", "httpx", "challenger"]] },
      { title: "Type Checkers", entries: [["mypy", "mypy", "incumbent"], ["pyright", "pyright", "challenger"], ["basedpyright", "basedpyright", "challenger2"]] },
      { title: "Web Frameworks", entries: [["flask", "flask", "incumbent"], ["django", "django", "incumbent2"], ["fastapi", "fastapi", "challenger"]] },
      { title: "Validation", entries: [["marshmallow", "marshmallow", "incumbent"], ["pydantic", "pydantic", "challenger"]] },
    ],
    js: [
      { title: "Bundlers", entries: [["webpack", "webpack", "incumbent"], ["esbuild", "esbuild", "challenger2"], ["vite", "vite", "challenger"]] },
      { title: "Test Runners", entries: [["jest", "jest", "incumbent"], ["vitest", "vitest", "challenger"]] },
      { title: "Lint & Format", entries: [["eslint", "eslint", "incumbent"], ["prettier", "prettier", "incumbent2"], ["@biomejs/biome", "biome", "challenger"]] },
      { title: "Schema Validation", entries: [["yup", "yup", "incumbent"], ["zod", "zod", "challenger"], ["valibot", "valibot", "challenger2"]] },
      { title: "Date Utilities", entries: [["moment", "moment", "incumbent"], ["date-fns", "date-fns", "challenger2"], ["dayjs", "dayjs", "challenger"]] },
      { title: "ORM & Query", entries: [["typeorm", "typeorm", "incumbent"], ["prisma", "prisma", "challenger2"], ["drizzle-orm", "drizzle", "challenger"]] },
    ],
    rust: [
      { title: "Web Frameworks", entries: [["actix-web", "actix-web", "incumbent"], ["axum", "axum", "challenger"]] },
      { title: "CLI Parsing", entries: [["structopt", "structopt", "incumbent"], ["clap", "clap", "challenger"]] },
      { title: "Error Handling", entries: [["failure", "failure", "incumbent"], ["anyhow", "anyhow", "challenger"], ["thiserror", "thiserror", "challenger2"]] },
      { title: "Logging & Tracing", entries: [["log", "log", "incumbent"], ["tracing", "tracing", "challenger"]] },
      { title: "Async Runtimes", entries: [["async-std", "async-std", "incumbent"], ["tokio", "tokio", "challenger"]] },
      { title: "HTTP Clients", entries: [["hyper", "hyper", "incumbent"], ["reqwest", "reqwest", "challenger"]] },
    ],
    go: [
      { title: "HTTP Routers", entries: [["github.com/gorilla/mux", "gorilla/mux", "incumbent"], ["github.com/gin-gonic/gin", "gin", "challenger2"], ["github.com/go-chi/chi/v5", "chi", "challenger"]] },
      { title: "Structured Logging", entries: [["github.com/sirupsen/logrus", "logrus", "incumbent"], ["go.uber.org/zap", "zap", "challenger2"], ["github.com/rs/zerolog", "zerolog", "challenger"]] },
      { title: "ORM & SQL", entries: [["github.com/jinzhu/gorm", "jinzhu/gorm", "incumbent"], ["github.com/jmoiron/sqlx", "sqlx", "incumbent2"], ["gorm.io/gorm", "gorm.io/gorm", "challenger"]] },
      { title: "UUID Libraries", entries: [["github.com/satori/go.uuid", "satori/uuid", "incumbent"], ["github.com/google/uuid", "google/uuid", "challenger"]] },
    ],
  };

  const drawMig = () => {
    const rows = telemetry.stack_migrations?.[activeEco] || [];
    if (!rows.length) return;
    const panels = MIGRATION_PANELS[activeEco] || [];
    const ecoNames = { python: "Python", js: "JS / TS", rust: "Rust", go: "Go" };
    container.querySelector("#migrations-title").textContent = `${ecoNames[activeEco] || activeEco} tooling migrations`;
    container.querySelector("#migrations-legend").innerHTML = `
      <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.frost}"></span>Incumbent</span>
      <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.terracotta}"></span>Primary challenger</span>
      <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.lapis}"></span>Secondary challenger</span>
    `;
    drawMigrationPanels(container.querySelector("#migrations-chart"), rows, panels);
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

function drawMigrationPanels(container, rows, panels) {
  const d3 = window.d3;
  const roleStyles = {
    incumbent: { color: COLORS.frost, lw: 1.9, r: 2.8, bold: false },
    incumbent2: { color: COLORS.mutedBar, lw: 1.7, r: 2.5, bold: false },
    challenger: { color: COLORS.terracotta, lw: 2.4, r: 3.2, bold: true },
    challenger2: { color: COLORS.lapis, lw: 2.0, r: 2.8, bold: false },
  };
  const validPanels = panels.filter((p) => p.entries.some(([pkg]) => pkg in rows[0]));
  container.innerHTML = `<div class="obs-grid-2 migrations-panel-grid"></div>`;
  const grid = container.querySelector(".migrations-panel-grid");

  const years = rows.map((r) => r.snap_year);
  const xMin = Math.min(...years);
  const xMax = Math.max(...years);
  const tickYears = years.filter((yr) => yr === xMin || yr === xMax || (yr % 4 === 0 && xMax - yr >= 4));

  validPanels.forEach((panel) => {
    const cell = document.createElement("div");
    cell.className = "migration-panel-cell";
    cell.innerHTML = `<div class="telemetry-stat-label">${panel.title}</div><div class="mig-slot"></div>`;
    grid.appendChild(cell);

    const W = 400;
    const H = 195;
    const m = { top: 14, right: 112, bottom: 26, left: 58 };
    const iw = W - m.left - m.right;
    const ih = H - m.top - m.bottom;

    const svg = makeSvg(cell.querySelector(".mig-slot"), W, H);
    const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

    const activeEntries = panel.entries.filter(([pkg]) => pkg in rows[0]);
    const maxY = Math.max(1, d3.max(rows, (r) => d3.max(activeEntries, ([pkg]) => r[pkg] || 0)) || 1);
    const x = d3.scaleLinear().domain([xMin - 0.3, xMax + 0.3]).range([0, iw]);
    const y = d3.scaleLinear().domain([0, maxY * 1.24]).range([ih, 0]);

    addGrid(g, y, iw, { axis: "y", ticks: 4 });
    g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).tickValues(tickYears).tickFormat(d3.format("d"))).call(styleAxis);
    g.append("g").call(d3.axisLeft(y).ticks(4)).call((ax) => styleAxis(ax, { hideDomain: true }));
    g.append("text")
      .attr("transform", "rotate(-90)")
      .attr("x", -ih / 2)
      .attr("y", -44)
      .attr("text-anchor", "middle")
      .attr("fill", COLORS.frost)
      .style("font-family", "var(--font-mono)")
      .style("font-size", "12px")
      .text("Repos");

    const line = d3.line().x((d) => x(d.yr)).y((d) => y(d.val)).curve(d3.curveMonotoneX);
    const endpoints = [];

    activeEntries.forEach(([pkg, shortLbl, role]) => {
      const st = roleStyles[role] || roleStyles.incumbent;
      const pts = rows.map((r) => ({ yr: r.snap_year, val: r[pkg] || 0 }));
      g.append("path").datum(pts).attr("fill", "none").attr("stroke", st.color).attr("stroke-width", st.lw).attr("d", line);
      const last = pts[pts.length - 1];
      endpoints.push({ x: x(last.yr), y: y(last.val), label: `${shortLbl} (${last.val})`, color: st.color, bold: st.bold });
      g.selectAll(null)
        .data(pts.filter((_, i) => i % 2 === 0 || i === pts.length - 1))
        .enter()
        .append("circle")
        .attr("cx", (d) => x(d.yr))
        .attr("cy", (d) => y(d.val))
        .attr("r", st.r)
        .attr("fill", st.color)
        .on("mousemove", (e, d) => showTip(e, `<strong>${shortLbl}</strong> (${d.yr})<br>Repos: ${d.val.toLocaleString()}`))
        .on("mouseleave", hideTip);
    });

    placeDirectLabels(endpoints, 6, ih - 6, 13).forEach((ep) => {
      g.append("text")
        .attr("class", "swd-val-label")
        .attr("x", ep.x + 6)
        .attr("y", ep.placedY + 4)
        .attr("fill", ep.color)
        .style("font-family", "var(--font-mono)")
        .style("font-size", "13px")
        .style("font-weight", ep.bold ? "600" : "400")
        .text(ep.label);
    });
  });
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
  const H = 390;
  const m = { top: 14, right: 28, bottom: 44, left: 112 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const maxAbs = d3.max(top, (d) => Math.abs(d.delta_pp)) || 5;
  const x = d3.scaleLinear().domain([-maxAbs * 1.34, maxAbs * 1.34]).range([0, iw]);
  const y = d3.scaleBand().domain(top.map((d) => d.language)).range([ih, 0]).padding(0.32);

  addGrid(g, x, ih, { axis: "x", ticks: 5 });
  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickFormat((v) => `${v > 0 ? "+" : ""}${v} pp`)).call(styleAxis);
  g.append("text").attr("x", iw / 2).attr("y", ih + 38).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Share change (percentage points)");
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
    .style("font-size", "13px")
    .style("font-weight", "600")
    .text((d) => `${d.delta_pp > 0 ? "+" : ""}${d.delta_pp.toFixed(2)} pp`);
}

/* ---------------- DRILLDOWN 3: AI & BOT TELEMETRY ---------------- */
function renderAiTab(container, telemetry) {
  const ai = telemetry.ai_telemetry || {};
  const agents = ai.agents_share || [];
  const topAgent = [...agents].sort((a, b) => b.share_pct - a.share_pct)[0];
  const surgeRows = (ai.monthly_surge || []).map((d, i) => ({
    ...d,
    idx: i,
    total_pct: (d.coauthor_pct || 0) + (d.autonomous_bot_pct || 0),
  }));
  const peakRow = surgeRows.reduce((best, d) => (d.total_pct > (best?.total_pct ?? -1) ? d : best), null);
  const langYear = (ai.by_language_year || []).map((d) => ({
    ...d,
    display_lang: d.language === "Typescript_Js" ? "TypeScript / JS" : d.language,
  }));
  const topLangYear = [...langYear].sort((a, b) => b.ai_commits - a.ai_commits)[0];

  container.innerHTML = `
    <div class="obs-chart-stack">
      <div class="obs-card">
        <h3 class="obs-card-title">AI co-authored commits reached ${(peakRow?.coauthor_pct ?? 0).toFixed(1)}% at peak</h3>
        <p class="obs-card-sub">How fast did explicit AI co-authoring and autonomous bots grow? (2025–2026)</p>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>AI co-authored</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>Autonomous AI bots</span>
        </div>
        <div id="ai-surge-chart"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">Bot commits averaged ${telemetry.bot_share_avg?.curr_avg ?? "--"}% in ${telemetry.window?.curr_label || "2026"} vs. ${telemetry.bot_share_avg?.prev_avg ?? "--"}%</h3>
        <p class="obs-card-sub">How much monthly commit volume comes from automated bots?</p>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.frost}"></span>${telemetry.window?.prev_label || "2025"}</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.seafoam}"></span>${telemetry.window?.curr_label || "2026"}</span>
        </div>
        <div id="bot-share-chart"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">${topAgent ? `${topAgent.agent} leads explicit AI attribution (${topAgent.share_pct}%)` : "Observable AI agent share"}</h3>
        <p class="obs-card-sub">Which AI agents appear most often in commit trailers? (Excludes silent autocomplete)</p>
        <div id="ai-agents-chart" style="margin-top:12px"></div>
      </div>

      <div class="obs-card">
        <h3 class="obs-card-title">2023–2026 repos carry higher AI share across languages</h3>
        <p class="obs-card-sub">How does AI commit share differ between Pre-2018 and 2023–2026 codebases?</p>
        <div class="obs-chart-legend" style="margin-top:8px">
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.ember}"></span>Pre-2018</span>
          <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.nebula}"></span>2023–2026</span>
        </div>
        <div id="ai-lang-era-chart"></div>
      </div>

      ${langYear.length ? `
      <div class="obs-card">
        <h3 class="obs-card-title">${topLangYear ? `${topLangYear.display_lang} led in total AI-written commits (${topLangYear.ai_commits.toLocaleString()})` : "AI-written commits by language"}</h3>
        <p class="obs-card-sub">Total AI-attributed commits and share of ecosystem commits (${telemetry.window?.curr_label || "2026"})</p>
        <div id="ai-lang-year-chart" style="margin-top:12px"></div>
      </div>` : ""}
    </div>

    <div class="obs-card">
      <h3 class="obs-card-title">High-AI months burst nearly 2x as often and use 2x more conventional commits</h3>
      <p class="obs-card-sub">Commit hygiene comparison across Zero-AI (0%), Low-AI (&lt;10%), and High-AI (&ge;10%) repo-months</p>
      <div class="obs-chart-legend" style="margin-top:8px">
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.frost}"></span>Zero-AI (0%)</span>
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.lapis}"></span>Low-AI (&lt;10%)</span>
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${COLORS.terracotta}"></span>High-AI (&ge;10%)</span>
      </div>
      <div id="ai-hygiene-chart" style="margin-top:12px"></div>
    </div>
  `;

  const botRows = (telemetry.bot_share_monthly || []).map((d, i) => ({ ...d, idx: i }));
  drawMultiLineChart(
    container.querySelector("#bot-share-chart"),
    [
      { label: telemetry.window?.prev_label || "2025", color: COLORS.frost, data: botRows.map((d) => ({ x: d.idx, y: d.prev_pct, ...d })) },
      { label: telemetry.window?.curr_label || "2026", color: COLORS.seafoam, data: botRows.map((d) => ({ x: d.idx, y: d.curr_pct, ...d })) },
    ],
    { xKey: "x", yKey: "y", xLabel: "Month index (Dec → Nov)", yLabel: "Bot commit share (%)", yFormat: (v) => `${v}%`, areaFill: true, endLabels: false, tooltipHtml: (pt, s) => `<strong>${s.label} · ${pt.month}</strong><br>Bot share: ${pt.y}%` }
  );

  drawMultiLineChart(
    container.querySelector("#ai-surge-chart"),
    [
      { label: "AI co-authored", color: COLORS.ember, data: surgeRows.map((d) => ({ x: d.idx, y: d.coauthor_pct, ...d })) },
      { label: "Autonomous bots", color: COLORS.nebula, data: surgeRows.map((d) => ({ x: d.idx, y: d.autonomous_bot_pct, ...d })) },
    ],
    {
      xKey: "x",
      yKey: "y",
      xLabel: "Months (2025-01 → 2026-12)",
      yLabel: "AI commit share (%)",
      yFormat: (v) => `${v}%`,
      areaFill: true,
      endLabels: false,
      tooltipHtml: (pt, s) => `<strong>${s.label} (${pt.month})</strong><br>Share: ${pt.y}%`,
    }
  );

  drawHorizontalBars(container.querySelector("#ai-agents-chart"), ai.agents_share || []);
  drawDumbbell(container.querySelector("#ai-lang-era-chart"), ai.by_language_era || []);
  if (langYear.length) {
    drawLanguageYearBars(container.querySelector("#ai-lang-year-chart"), langYear);
  }
  drawHygieneDotPlot(container.querySelector("#ai-hygiene-chart"), ai.hygiene_by_tier || []);
}

function drawHorizontalBars(container, agents) {
  const d3 = window.d3;
  const rows = [...agents].sort((a, b) => a.share_pct - b.share_pct);
  const W = 840;
  const H = 310;
  const m = { top: 12, right: 64, bottom: 44, left: 124 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const x = d3.scaleLinear().domain([0, (d3.max(rows, (d) => d.share_pct) || 100) * 1.24]).range([0, iw]);
  const y = d3.scaleBand().domain(rows.map((d) => d.agent)).range([ih, 0]).padding(0.32);
  const barColor = (i) => (i === rows.length - 1 ? COLORS.nebula : i === rows.length - 2 ? COLORS.seafoam : COLORS.mutedBar);

  addGrid(g, x, ih, { axis: "x", ticks: 4 });
  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickFormat((v) => `${v}%`)).call(styleAxis);
  g.append("text").attr("x", iw / 2).attr("y", ih + 38).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Share of explicit AI commits (%)");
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
    .style("font-size", "13px")
    .style("font-weight", "600")
    .text((d) => `${d.share_pct}%`);
}

function drawDumbbell(container, rows) {
  const d3 = window.d3;
  const W = 840;
  const H = 330;
  const m = { top: 14, right: 48, bottom: 48, left: 132 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const maxVal = d3.max(rows, (d) => Math.max(d.pre_2018_pct, d.ai_era_pct)) || 20;
  const x = d3.scaleLinear().domain([0, maxVal * 1.2]).range([0, iw]);
  const y = d3.scaleBand().domain(rows.map((d) => d.language)).range([ih, 0]).padding(0.36);

  addGrid(g, x, ih, { axis: "x", ticks: 5 });
  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickFormat((v) => `${v}%`)).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("text").attr("x", iw / 2).attr("y", ih + 38).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("AI-attributed commit share (%)");
  g.append("g").call(d3.axisLeft(y)).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("text").attr("transform", "rotate(-90)").attr("x", -ih / 2).attr("y", -114).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Language");

  rows.forEach((d) => {
    const cy = y(d.language) + y.bandwidth() / 2;
    g.append("line").attr("x1", x(d.pre_2018_pct)).attr("x2", x(d.ai_era_pct)).attr("y1", cy).attr("y2", cy).attr("stroke", COLORS.mutedBar).attr("stroke-width", 2.2);
    g.append("circle").attr("cx", x(d.pre_2018_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.ember)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>Pre-2018: ${d.pre_2018_pct}%`))
      .on("mouseleave", hideTip);
    g.append("circle").attr("cx", x(d.ai_era_pct)).attr("cy", cy).attr("r", 5).attr("fill", COLORS.nebula)
      .on("mousemove", (e) => showTip(e, `<strong>${d.language}</strong><br>2023–2026: ${d.ai_era_pct}%`))
      .on("mouseleave", hideTip);
  });
}

function drawLanguageYearBars(container, rows) {
  const d3 = window.d3;
  const sorted = [...rows].sort((a, b) => a.ai_commits - b.ai_commits);
  const W = 840;
  const H = Math.max(245, sorted.length * 42 + 64);
  const m = { top: 12, right: 120, bottom: 44, left: 148 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const maxC = d3.max(sorted, (d) => d.ai_commits) || 1;
  const x = d3.scaleLinear().domain([0, maxC * 1.15]).range([0, iw]);
  const y = d3.scaleBand().domain(sorted.map((d) => d.display_lang)).range([ih, 0]).padding(0.36);

  addGrid(g, x, ih, { axis: "x", ticks: 4 });
  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickFormat(d3.format("~s"))).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("text").attr("x", iw / 2).attr("y", ih + 38).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Total AI-attributed commits");
  g.append("g").call(d3.axisLeft(y)).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("text").attr("transform", "rotate(-90)").attr("x", -ih / 2).attr("y", -128).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Language");

  g.selectAll("rect")
    .data(sorted)
    .enter()
    .append("rect")
    .attr("x", 0)
    .attr("y", (d) => y(d.display_lang))
    .attr("width", (d) => x(d.ai_commits))
    .attr("height", y.bandwidth())
    .attr("rx", 2)
    .attr("fill", (_, i) => (i === sorted.length - 1 ? COLORS.lapis : COLORS.mutedBar))
    .on("mousemove", (event, d) => showTip(event, `<strong>${d.display_lang}</strong><br>${d.ai_commits.toLocaleString()} AI commits (${d.ai_share_pct}%)`))
    .on("mouseleave", hideTip);

  g.selectAll("text.swd-val-label")
    .data(sorted)
    .enter()
    .append("text")
    .attr("class", "swd-val-label")
    .attr("x", (d) => x(d.ai_commits) + 6)
    .attr("y", (d) => y(d.display_lang) + y.bandwidth() / 2 + 4)
    .attr("fill", (_, i) => (i === sorted.length - 1 ? COLORS.lapis : COLORS.mist))
    .style("font-family", "var(--font-mono)")
    .style("font-size", "13px")
    .style("font-weight", (_, i) => (i === sorted.length - 1 ? "600" : "400"))
    .text((d) => `${d.ai_commits.toLocaleString()} (${d.ai_share_pct.toFixed(1)}%)`);
}

function drawHygieneDotPlot(container, rows) {
  const d3 = window.d3;
  const tiers = [
    { name: "Zero-AI (0%)", color: COLORS.frost },
    { name: "Low-AI (<10%)", color: COLORS.lapis },
    { name: "High-AI (>=10%)", color: COLORS.terracotta },
  ];
  const metricsSpec = [
    { key: "explicit_revert_pct", label: "Explicit Reverts (%)" },
    { key: "weekend_pct", label: "Weekend Commits (%)" },
    { key: "burst_5m_pct", label: "<5m Burst Commits (%)" },
    { key: "conventional_pct", label: "Conventional Commits (%)" },
  ];
  const byTier = Object.fromEntries(rows.map((r) => [r.tier, r]));
  const allVals = metricsSpec.flatMap((m) => tiers.map((t) => byTier[t.name]?.[m.key] ?? 0));
  const maxX = Math.max(10, d3.max(allVals) || 10);

  const W = 840;
  const H = 280;
  const m = { top: 18, right: 32, bottom: 48, left: 224 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = makeSvg(container, W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);
  const x = d3.scaleLinear().domain([-2, maxX * 1.15]).range([0, iw]);
  const y = d3.scaleBand().domain(metricsSpec.map((s) => s.label)).range([ih, 0]).padding(0.35);

  addGrid(g, x, ih, { axis: "x", ticks: 6 });
  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(6).tickFormat((v) => `${v}%`)).call(styleAxis);
  g.append("text").attr("x", iw / 2).attr("y", ih + 38).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Share of commits (%)");
  g.append("g").call(d3.axisLeft(y)).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("text").attr("transform", "rotate(-90)").attr("x", -ih / 2).attr("y", -206).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Hygiene metric");

  metricsSpec.forEach((spec) => {
    const cy = y(spec.label) + y.bandwidth() / 2;
    const vals = tiers.map((t) => byTier[t.name]?.[spec.key] ?? 0);

    g.append("line")
      .attr("x1", x(Math.min(...vals)))
      .attr("x2", x(Math.max(...vals)))
      .attr("y1", cy)
      .attr("y2", cy)
      .attr("stroke", "rgba(16, 27, 38, 0.16)")
      .attr("stroke-width", 3);

    tiers.forEach((t, idx) => {
      const val = vals[idx];
      g.append("circle")
        .attr("cx", x(val))
        .attr("cy", cy)
        .attr("r", 5.5)
        .attr("fill", t.color)
        .style("cursor", "crosshair")
        .on("mousemove", (e) => showTip(e, `<strong>${t.name}</strong><br>${spec.label}: ${val.toFixed(2)}%`))
        .on("mouseleave", hideTip);
    });
  });
}

/* ---------------- DRILLDOWN 4: RETENTION BY SIZE ---------------- */
function renderRetentionTab(container, telemetry) {
  const rows = telemetry.retention_by_size || [];
  container.innerHTML = `
    <div class="obs-card">
      <h3 class="obs-card-title">1-year retention across repository size tiers</h3>
      <p class="obs-card-sub">Does codebase size change how long original code survives? (${telemetry.window?.prev_label || "2025"} vs. ${telemetry.window?.curr_label || "2026"})</p>
      <div id="retention-legend" class="obs-chart-legend"></div>
      <div id="retention-slope-chart"></div>
    </div>
  `;

  const d3 = window.d3;
  const W = 760;
  const H = 310;
  const m = { top: 32, right: 36, bottom: 42, left: 74 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const tierColors = [COLORS.seafoam, COLORS.ember, COLORS.slate, COLORS.nebula];
  const prevLbl = telemetry.window?.prev_label || "2025";
  const currLbl = telemetry.window?.curr_label || "2026";
  container.querySelector("#retention-legend").innerHTML = rows
    .map((d, idx) => {
      const color = tierColors[idx % tierColors.length];
      return `<span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${color}"></span>${d.tier}</span>`;
    })
    .join("");

  const svg = makeSvg(container.querySelector("#retention-slope-chart"), W, H);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const allVals = rows.flatMap((d) => [d.prev_pct, d.curr_pct]).filter(Number.isFinite);
  const minVal = d3.min(allVals) ?? 0;
  const maxVal = d3.max(allVals) ?? 100;
  const span = Math.max(2, maxVal - minVal);
  const pad = Math.max(2, span * 0.28);
  const y = d3.scaleLinear()
    .domain([Math.max(0, Math.floor(minVal - pad)), Math.min(100, Math.ceil(maxVal + pad))])
    .nice()
    .range([ih, 0]);

  addGrid(g, y, iw, { axis: "y", ticks: 5 });
  g.append("g").call(d3.axisLeft(y).ticks(5).tickFormat((v) => `${v}%`)).call((ax) => styleAxis(ax, { hideDomain: true }));
  g.append("text").attr("transform", "rotate(-90)").attr("x", -ih / 2).attr("y", -54).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("1-year retention (%)");
  g.append("text").attr("x", iw / 2).attr("y", ih + 30).attr("text-anchor", "middle").attr("fill", COLORS.frost).style("font-family", "var(--font-mono)").style("font-size", "12px").text("Comparison window");
  g.append("text").attr("x", 0).attr("y", -12).attr("fill", COLORS.mist).style("font-family", "var(--font-mono)").style("font-size", "13px").text(prevLbl);
  g.append("text").attr("x", iw).attr("y", -12).attr("text-anchor", "end").attr("fill", COLORS.nebula).style("font-family", "var(--font-mono)").style("font-size", "13px").text(currLbl);

  rows.forEach((d, idx) => {
    const color = tierColors[idx % tierColors.length];
    const tip = `<strong>${d.tier}</strong><br>${prevLbl}: ${d.prev_pct.toFixed(1)}%<br>${currLbl}: ${d.curr_pct.toFixed(1)}% (n=${d.curr_repos})`;
    g.append("line")
      .attr("x1", 0).attr("x2", iw).attr("y1", y(d.prev_pct)).attr("y2", y(d.curr_pct))
      .attr("stroke", color).attr("stroke-width", 2.5)
      .style("cursor", "pointer")
      .on("mousemove", (e) => showTip(e, tip))
      .on("mouseleave", hideTip);
    g.append("circle").attr("cx", 0).attr("cy", y(d.prev_pct)).attr("r", 5).attr("fill", color)
      .on("mousemove", (e) => showTip(e, tip))
      .on("mouseleave", hideTip);
    g.append("circle").attr("cx", iw).attr("cy", y(d.curr_pct)).attr("r", 5).attr("fill", color)
      .on("mousemove", (e) => showTip(e, tip))
      .on("mouseleave", hideTip);
  });
}
