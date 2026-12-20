/**
 * explore.js - Corpus Explorer (#explore) filterable directory & scatter map.
 */

const PAGE_SIZE = 50;

function getSizeTier(lines) {
  if (lines < 10000) return "Small";
  if (lines < 100000) return "Medium";
  if (lines < 500000) return "Large";
  return "Monorepo";
}

export function renderCorpusExplorer(root, indexData, onSelectRepo) {
  const repos = indexData.repos || [];
  const languages = Array.from(
    new Set(repos.map((r) => r.primary_language).filter(Boolean))
  ).sort();
  const eras = Array.from(
    new Set(repos.map((r) => r.era_cohort).filter(Boolean))
  ).sort();

  const state = {
    query: "",
    language: "",
    era: "",
    size: "",
    status: "",
    sortKey: "stargazer_count",
    sortDir: "desc",
    page: 1,
    showMap: false,
  };

  root.innerHTML = `
    <header class="obs-header">
      <h1>Corpus Explorer</h1>
      <p>Search, filter, and compare all ${repos.length.toLocaleString()} repositories in the ${indexData.quarter || "2026_Q4"} index. Click any repository to inspect its geological strata.</p>
    </header>

    <div class="explorer-controls">
      <input type="text" id="exp-search" class="explorer-search" placeholder="Filter by owner/repo…" />
      <select id="exp-lang" class="explorer-select" aria-label="Filter by language">
        <option value="">All Languages</option>
        ${languages.map((l) => `<option value="${l}">${l}</option>`).join("")}
      </select>
      <select id="exp-era" class="explorer-select" aria-label="Filter by era">
        <option value="">All Eras</option>
        ${eras.map((e) => `<option value="${e}">${e}</option>`).join("")}
      </select>
      <select id="exp-size" class="explorer-select" aria-label="Filter by size tier">
        <option value="">All Sizes</option>
        <option value="Small">Small (&lt;10k)</option>
        <option value="Medium">Medium (10k–100k)</option>
        <option value="Large">Large (100k–500k)</option>
        <option value="Monorepo">Monorepo (500k+)</option>
      </select>
      <select id="exp-status" class="explorer-select" aria-label="Filter by scrape status">
        <option value="">All Statuses</option>
        <option value="completed">completed</option>
        <option value="partial">partial</option>
      </select>
      <button type="button" id="exp-map-toggle" class="obs-subtab">Corpus Scatter Map</button>
    </div>

    <div id="exp-scatter-card" class="obs-card hidden" style="margin-bottom: 1.5rem">
      <div class="obs-card-head">
        <div>
          <h2 class="obs-card-title">Corpus Map: Size vs. Mean Code Age</h2>
          <p class="obs-card-sub">Log source lines (X) vs. mean age in years (Y), sized by stars. Click any dot to open its observatory.</p>
        </div>
      </div>
      <div id="exp-scatter-chart"></div>
    </div>

    <div class="explorer-meta-row">
      <span id="exp-count"></span>
      <span id="exp-page-info"></span>
    </div>

    <div class="explorer-table-wrap">
      <table class="explorer-table">
        <thead>
          <tr>
            <th data-sort="repo_id">Repository</th>
            <th data-sort="primary_language">Language</th>
            <th data-sort="era_cohort">Era</th>
            <th data-sort="stargazer_count">Stars</th>
            <th data-sort="latest_source_lines">Source Lines</th>
            <th data-sort="latest_mean_age_years">Mean Age (yrs)</th>
            <th data-sort="months_captured">Months</th>
            <th data-sort="latest_ai_share">AI %</th>
            <th data-sort="latest_bot_share">Bot %</th>
          </tr>
        </thead>
        <tbody id="exp-tbody"></tbody>
      </table>
    </div>

    <div class="explorer-pagination">
      <button type="button" id="exp-prev" class="obs-mini-btn">← Prev</button>
      <span id="exp-page-num"></span>
      <button type="button" id="exp-next" class="obs-mini-btn">Next →</button>
    </div>
  `;

  const searchEl = root.querySelector("#exp-search");
  const langEl = root.querySelector("#exp-lang");
  const eraEl = root.querySelector("#exp-era");
  const sizeEl = root.querySelector("#exp-size");
  const statusEl = root.querySelector("#exp-status");
  const mapToggle = root.querySelector("#exp-map-toggle");
  const mapCard = root.querySelector("#exp-scatter-card");
  const tbody = root.querySelector("#exp-tbody");

  function getFiltered() {
    const q = state.query.trim().toLowerCase();
    const list = repos.filter((r) => {
      if (q && !r.repo_id.toLowerCase().includes(q) && !r.slug.toLowerCase().includes(q)) return false;
      if (state.language && r.primary_language !== state.language) return false;
      if (state.era && r.era_cohort !== state.era) return false;
      if (state.size && getSizeTier(r.latest_source_lines || 0) !== state.size) return false;
      if (state.status && r.scrape_status !== state.status) return false;
      return true;
    });

    list.sort((a, b) => {
      const va = a[state.sortKey] ?? "";
      const vb = b[state.sortKey] ?? "";
      if (typeof va === "number" && typeof vb === "number") {
        return state.sortDir === "asc" ? va - vb : vb - va;
      }
      return state.sortDir === "asc"
        ? String(va).localeCompare(String(vb))
        : String(vb).localeCompare(String(va));
    });
    return list;
  }

  function update() {
    const filtered = getFiltered();
    const totalPages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
    if (state.page > totalPages) state.page = totalPages;

    const start = (state.page - 1) * PAGE_SIZE;
    const slice = filtered.slice(start, start + PAGE_SIZE);

    root.querySelector("#exp-count").textContent = `Showing ${filtered.length.toLocaleString()} of ${repos.length.toLocaleString()} repositories`;
    root.querySelector("#exp-page-info").textContent = `Sorted by ${state.sortKey} (${state.sortDir})`;
    root.querySelector("#exp-page-num").textContent = `Page ${state.page} of ${totalPages}`;
    root.querySelector("#exp-prev").disabled = state.page <= 1;
    root.querySelector("#exp-next").disabled = state.page >= totalPages;

    tbody.innerHTML = slice
      .map(
        (r) => `
      <tr data-slug="${r.slug}">
        <td class="explorer-repo-name">${r.repo_id}</td>
        <td>${r.primary_language || "--"}</td>
        <td>${r.era_cohort || "--"}</td>
        <td>${(r.stargazer_count ?? 0).toLocaleString()}</td>
        <td>${(r.latest_source_lines ?? 0).toLocaleString()}</td>
        <td>${r.latest_mean_age_years != null ? r.latest_mean_age_years.toFixed(2) : "--"}</td>
        <td>${r.months_captured ?? "--"}</td>
        <td>${r.latest_ai_share != null ? r.latest_ai_share.toFixed(2) + "%" : "--"}</td>
        <td>${r.latest_bot_share != null ? r.latest_bot_share.toFixed(2) + "%" : "--"}</td>
      </tr>`
      )
      .join("");

    if (state.showMap) {
      renderScatterMap(root.querySelector("#exp-scatter-chart"), filtered, onSelectRepo);
    }
  }

  tbody.addEventListener("click", (e) => {
    const tr = e.target.closest("tr[data-slug]");
    if (tr) onSelectRepo(tr.dataset.slug);
  });

  root.querySelectorAll(".explorer-table th[data-sort]").forEach((th) => {
    th.addEventListener("click", () => {
      const key = th.dataset.sort;
      if (state.sortKey === key) {
        state.sortDir = state.sortDir === "asc" ? "desc" : "asc";
      } else {
        state.sortKey = key;
        state.sortDir = typeof repos[0]?.[key] === "number" ? "desc" : "asc";
      }
      state.page = 1;
      update();
    });
  });

  searchEl.addEventListener("input", () => { state.query = searchEl.value; state.page = 1; update(); });
  langEl.addEventListener("change", () => { state.language = langEl.value; state.page = 1; update(); });
  eraEl.addEventListener("change", () => { state.era = eraEl.value; state.page = 1; update(); });
  sizeEl.addEventListener("change", () => { state.size = sizeEl.value; state.page = 1; update(); });
  statusEl.addEventListener("change", () => { state.status = statusEl.value; state.page = 1; update(); });

  root.querySelector("#exp-prev").addEventListener("click", () => {
    if (state.page > 1) { state.page--; update(); }
  });
  root.querySelector("#exp-next").addEventListener("click", () => {
    state.page++;
    update();
  });

  mapToggle.addEventListener("click", () => {
    state.showMap = !state.showMap;
    mapToggle.classList.toggle("active", state.showMap);
    mapCard.classList.toggle("hidden", !state.showMap);
    if (state.showMap) update();
  });

  update();
}

function renderScatterMap(container, repos, onSelectRepo) {
  const d3 = window.d3;
  const pts = repos.filter((r) => (r.latest_source_lines || 0) > 10 && r.latest_mean_age_years != null);
  container.innerHTML = "";
  if (!pts.length) {
    container.innerHTML = `<p class="obs-card-sub">No matching repositories with source lines &gt; 10.</p>`;
    return;
  }

  const W = 900;
  const H = 360;
  const m = { top: 16, right: 24, bottom: 42, left: 54 };
  const iw = W - m.left - m.right;
  const ih = H - m.top - m.bottom;

  const svg = d3
    .select(container)
    .append("svg")
    .attr("class", "obs-chart-svg")
    .attr("viewBox", `0 0 ${W} ${H}`);
  const g = svg.append("g").attr("transform", `translate(${m.left},${m.top})`);

  const x = d3
    .scaleLog()
    .domain([10, d3.max(pts, (d) => d.latest_source_lines) * 1.1])
    .range([0, iw]);
  const y = d3
    .scaleLinear()
    .domain([0, (d3.max(pts, (d) => d.latest_mean_age_years) || 10) * 1.05])
    .range([ih, 0]);
  const rScale = d3
    .scaleSqrt()
    .domain([0, d3.max(pts, (d) => d.stargazer_count || 0) || 1000])
    .range([2.5, 10]);

  const eraColor = {
    pre_2018: "oklch(72% 0.16 65)",
    "2018_2022": "oklch(62% 0.09 165)",
    "2023_2026": "oklch(68% 0.14 195)",
  };

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5, "~s"));
  g.append("g").call(d3.axisLeft(y).ticks(5));
  g.selectAll(".tick text, .domain, .tick line").attr("fill", "oklch(65% 0.015 255)").attr("stroke", "oklch(25% 0.01 260)");

  g.append("text")
    .attr("x", iw / 2)
    .attr("y", ih + 34)
    .attr("text-anchor", "middle")
    .attr("fill", "oklch(45% 0.015 255)")
    .style("font-size", "11px")
    .text("Latest Source Lines (log scale)");

  g.selectAll("circle")
    .data(pts)
    .enter()
    .append("circle")
    .attr("cx", (d) => x(d.latest_source_lines))
    .attr("cy", (d) => y(d.latest_mean_age_years))
    .attr("r", (d) => rScale(d.stargazer_count || 0))
    .attr("fill", (d) => eraColor[d.era_cohort] || "oklch(68% 0.14 195)")
    .attr("fill-opacity", 0.6)
    .attr("stroke", "oklch(2.5% 0.005 260)")
    .attr("stroke-width", 0.6)
    .style("cursor", "pointer")
    .on("click", (_, d) => onSelectRepo(d.slug))
    .append("title")
    .text((d) => `${d.repo_id} (${d.primary_language}) · ${d.latest_source_lines.toLocaleString()} lines · ${d.latest_mean_age_years.toFixed(2)} yrs`);
}
