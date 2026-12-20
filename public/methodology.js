/**
 * methodology.js - Hypotheses & Methodology (#methodology) view.
 */

export function renderMethodology(root, telemetryData) {
  const hyps = telemetryData.hypotheses || [];

  root.innerHTML = `
    <header class="obs-header">
      <h1>What we proved</h1>
      <p>Six statistical hypotheses (H1–H6), plain-language definitions, and open-data archives for the ${telemetryData.window?.curr_label || "2026"} release.</p>
    </header>

    <div class="obs-card" style="margin-bottom: 1.5rem">
      <div class="obs-card-head">
        <div>
          <h2 class="obs-card-title">H1–H6 Diverging Effect-Size Scorecard</h2>
          <p class="obs-card-sub">Standardized effect sizes on [-1, +1] (Cliff's δ, Pearson r, Spearman ρ). Click any hypothesis below to inspect H0, H1, and p_adj.</p>
        </div>
      </div>
      <div class="obs-chart-legend">
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:oklch(68% 0.14 195)"></span>Supported</span>
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:oklch(45% 0.015 255)"></span>Null Retained</span>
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
              <div><strong>Adjusted p-value:</strong> ${h.p_adj}</div>
              <div><strong>Sample sizes:</strong> n_left = ${(h.n_left ?? 0).toLocaleString()}, n_right = ${(h.n_right ?? 0).toLocaleString()}</div>
              <div><strong>H₀:</strong> ${h.h0}</div>
              <div><strong>H₁:</strong> ${h.h1}</div>
            </div>
          </details>`
          )
          .join("")}
      </div>
    </div>

    <div class="obs-card" style="margin-bottom: 1.5rem">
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
    </div>

    <div class="obs-card">
      <h2 class="obs-card-title">Open Data &amp; Reproducibility</h2>
      <p class="obs-card-sub">All raw git-blame Parquet tables, DuckDB warehouse exports, and extraction pipelines are publicly archived.</p>
      <div class="open-data-links">
        <a href="https://doi.org/10.5281/zenodo.25393776" target="_blank" rel="noopener noreferrer" class="open-data-link">Zenodo DOI: 10.5281/zenodo.25393776</a>
        <a href="https://huggingface.co/datasets/AsifSayyed/theseus-warehouse" target="_blank" rel="noopener noreferrer" class="open-data-link">Hugging Face: AsifSayyed/theseus-warehouse</a>
        <a href="https://github.com/Asifdotexe/theseus-dockyard" target="_blank" rel="noopener noreferrer" class="open-data-link">Pipeline: Asifdotexe/theseus-dockyard</a>
        <a href="https://github.com/Asifdotexe/Theseus" target="_blank" rel="noopener noreferrer" class="open-data-link">Frontend: Asifdotexe/Theseus</a>
      </div>
    </div>
  `;

  drawScorecard(root.querySelector("#hyp-scorecard-chart"), hyps, root);
}

function drawScorecard(container, hyps, root) {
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

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5));
  g.append("g").call(d3.axisLeft(y));
  g.selectAll(".tick text, .domain, .tick line")
    .attr("fill", "oklch(65% 0.015 255)")
    .attr("stroke", "oklch(25% 0.01 260)");

  g.append("line")
    .attr("x1", x(0))
    .attr("x2", x(0))
    .attr("y1", 0)
    .attr("y2", ih)
    .attr("stroke", "oklch(45% 0.015 255)");

  g.selectAll("rect")
    .data(hyps)
    .enter()
    .append("rect")
    .attr("x", (d) => (d.effect_size >= 0 ? x(0) : x(d.effect_size)))
    .attr("y", (d) => y(d.id))
    .attr("width", (d) => Math.max(3, Math.abs(x(d.effect_size) - x(0))))
    .attr("height", y.bandwidth())
    .attr("rx", 3)
    .attr("fill", (d) => (d.verdict === "Supported" ? "oklch(68% 0.14 195)" : "oklch(45% 0.015 255)"))
    .style("cursor", "pointer")
    .on("click", (_, d) => {
      const drawer = root.querySelector(`#hyp-drawer-${d.id}`);
      if (drawer) {
        drawer.open = true;
        drawer.scrollIntoView({ behavior: "smooth", block: "nearest" });
      }
    });

  g.selectAll(".eff-label")
    .data(hyps)
    .enter()
    .append("text")
    .attr("x", (d) => (d.effect_size >= 0 ? x(d.effect_size) + 6 : x(d.effect_size) - 6))
    .attr("y", (d) => y(d.id) + y.bandwidth() / 2 + 4)
    .attr("text-anchor", (d) => (d.effect_size >= 0 ? "start" : "end"))
    .attr("fill", "oklch(96% 0.003 255)")
    .style("font-family", "var(--font-mono)")
    .style("font-size", "11px")
    .text((d) => d.effect_size.toFixed(3));
}
