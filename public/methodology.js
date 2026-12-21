/**
 * methodology.js - Hypotheses & Methodology (#methodology) view.
 */

import { THEME } from "./theme.js";
import { initAccordionGroup } from "./ui.js";

export function renderMethodology(root, telemetryData) {
  const hyps = telemetryData.hypotheses || [];
  const fmtP = (p) => (p == null ? "--" : p === 0 || p < 0.001 ? "< 0.001" : String(p));

  root.innerHTML = `
    <header class="obs-header">
      <h1>What we proved</h1>
      <p>Six statistical hypotheses (H1–H6), plain-language definitions, and open-data archives for the ${telemetryData.window?.curr_label || "2026"} release.</p>
    </header>

    <div class="obs-card" style="margin-bottom: 1.5rem">
      <div class="obs-card-head">
        <div>
          <h2 class="obs-card-title">H1–H6 Diverging Effect-Size Scorecard</h2>
          <p class="obs-card-sub">Question: Which hypotheses hold up statistically? Standardized effect sizes on [-1, +1]. Click any row below to inspect.</p>
        </div>
      </div>
      <div class="obs-chart-legend">
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${THEME.terracotta}"></span>Supported</span>
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${THEME.frost}"></span>Null Retained</span>
      </div>
      <div id="hyp-scorecard-chart"></div>

      <div class="hyp-list">
        ${hyps
          .map(
            (h) => `
          <details class="hyp-drawer" id="hyp-drawer-${h.id}">
            <summary>
              <span><strong>${h.id}:</strong> ${h.question}</span>
              <span class="hyp-badge ${h.verdict === "Supported" ? "supported" : "retained"}">${h.verdict} · ${h.magnitude}</span>
            </summary>
            <div class="hyp-drawer-body">
              <div><strong>Answer:</strong> ${h.answer}</div>
              <div><strong>Method:</strong> ${h.method} (${h.metric_name})</div>
              <div><strong>Adjusted p-value:</strong> ${fmtP(h.p_adj)}</div>
              <div><strong>Sample sizes:</strong> Sample A = ${(h.n_left ?? 0).toLocaleString()}, Sample B = ${(h.n_right ?? 0).toLocaleString()}</div>
              <div><strong>Null (H₀):</strong> ${h.h0}</div>
              <div><strong>Alternative (H₁):</strong> ${h.h1}</div>
            </div>
          </details>`
          )
          .join("")}
      </div>
    </div>

    <section class="obs-ledger">
      <h2 class="obs-card-title" style="margin-bottom: 1rem">Metric &amp; Tier Definitions</h2>
      <div class="def-table-wrap">
      <table class="def-table">
        <tbody>
          <tr>
            <th>Matched Repositories</th>
            <td>Repositories present in both comparison windows (${telemetryData.window?.prev_label || "2025"} and ${telemetryData.window?.curr_label || "2026"}, n = ${telemetryData.window?.matched_repos?.toLocaleString() || "1,547"}) so year-over-year shifts reflect real change rather than sample composition.</td>
          </tr>
          <tr>
            <th>12-Month Retention</th>
            <td>Kaplan-Meier / cohort share of lines written in a given origin month that still survive unmodified in git blame 12 months later.</td>
          </tr>
          <tr>
            <th>Bot Commits</th>
            <td>Commits authored by known automation accounts (e.g. dependabot, renovate, github-actions[bot], or verified bot suffixes).</td>
          </tr>
          <tr>
            <th>AI-Attributed Commits</th>
            <td>Commits containing explicit AI co-author trailers or autonomous coding agent signatures (Claude, Copilot, Cursor, etc.). Excludes silent IDE autocomplete.</td>
          </tr>
          <tr>
            <th>Repository Size Tiers</th>
            <td><strong>Small:</strong> &lt;10k source lines · <strong>Medium:</strong> 10k–100k · <strong>Large:</strong> 100k–500k · <strong>Monorepo:</strong> 500k+ source lines.</td>
          </tr>
        </tbody>
      </table>
      </div>
    </section>

    <section class="obs-ledger">
      <h2 class="obs-card-title">Open Data &amp; Reproducibility</h2>
      <p class="obs-card-sub">All raw git-blame Parquet tables, DuckDB warehouse exports, and extraction pipelines are publicly archived.</p>
      <div class="open-data-links">
        <a href="https://doi.org/10.5281/zenodo.25393776" target="_blank" rel="noopener noreferrer" class="open-data-link">Zenodo DOI: 10.5281/zenodo.25393776</a>
        <a href="https://huggingface.co/datasets/AsifSayyed/theseus-warehouse" target="_blank" rel="noopener noreferrer" class="open-data-link">Hugging Face: AsifSayyed/theseus-warehouse</a>
        <a href="https://github.com/Asifdotexe/theseus-dockyard" target="_blank" rel="noopener noreferrer" class="open-data-link">Pipeline: Asifdotexe/theseus-dockyard</a>
        <a href="https://github.com/Asifdotexe/Theseus" target="_blank" rel="noopener noreferrer" class="open-data-link">Frontend: Asifdotexe/Theseus</a>
      </div>
    </section>
  `;

  const hypAccordion = initAccordionGroup(root, ".hyp-drawer", { multiple: true });
  drawScorecard(root.querySelector("#hyp-scorecard-chart"), hyps, hypAccordion);
}

function drawScorecard(container, hyps, hypAccordion) {
  const d3 = window.d3;
  if (!hyps.length) return;

  const W = 780;
  const H = Math.max(220, hyps.length * 44 + 40);
  const m = { top: 14, right: 64, bottom: 32, left: 68 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  container.innerHTML = "";
  const svg = d3
    .select(container)
    .append("svg")
    .attr("class", "obs-chart-svg")
    .attr("viewBox", `0 0 ${W} ${H}`);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const x = d3.scaleLinear().domain([-1, 1]).range([0, iw]);
  const y = d3.scaleBand().domain(hyps.map((h) => h.id)).range([0, ih]).padding(0.32);

  g.append("g").attr("class", "swd-grid").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickSize(-ih).tickFormat(""));
  g.selectAll(".swd-grid path.domain").remove();
  g.selectAll(".swd-grid line").attr("stroke", "rgba(26, 22, 18, 0.08)").attr("stroke-dasharray", "2,3");

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5));
  g.append("g").call(d3.axisLeft(y));
  g.selectAll(".tick text, .domain, .tick line")
    .attr("fill", THEME.mist)
    .attr("stroke", "rgba(31, 27, 22, 0.15)");

  g.append("line")
    .attr("x1", x(0))
    .attr("x2", x(0))
    .attr("y1", 0)
    .attr("y2", ih)
    .attr("stroke", THEME.frost);

  g.selectAll("rect")
    .data(hyps)
    .enter()
    .append("rect")
    .attr("x", (d) => (d.effect_size >= 0 ? x(0) : x(d.effect_size)))
    .attr("y", (d) => y(d.id))
    .attr("width", (d) => Math.max(3, Math.abs(x(d.effect_size) - x(0))))
    .attr("height", y.bandwidth())
    .attr("rx", 3)
    .attr("fill", (d) => (d.verdict === "Supported" ? THEME.terracotta : THEME.frost))
    .style("cursor", "pointer")
    .on("click", (_, d) => {
      hypAccordion?.openById(`hyp-drawer-${d.id}`);
      document.getElementById(`hyp-drawer-${d.id}`)?.scrollIntoView({ behavior: "smooth", block: "nearest" });
    });

  g.selectAll(".eff-label")
    .data(hyps)
    .enter()
    .append("text")
    .attr("class", "swd-val-label")
    .attr("x", (d) => (d.effect_size >= 0 ? x(d.effect_size) + 6 : x(d.effect_size) - 6))
    .attr("y", (d) => y(d.id) + y.bandwidth() / 2 + 4)
    .attr("text-anchor", (d) => (d.effect_size >= 0 ? "start" : "end"))
    .attr("fill", THEME.ink)
    .style("font-family", "var(--font-mono)")
    .style("font-size", "11px")
    .text((d) => d.effect_size.toFixed(3));
}
