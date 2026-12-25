/**
 * explore.js - Corpus Explorer (#explore) filterable directory & scatter map.
 */

import { THEME, formatEraLabel, formatQuarter } from "./theme.js";
import { enhanceGlideSelect } from "./ui.js";
import { applyBlurText, attachMagnet } from "./reactbits.js";

const PAGE_SIZE = 10;

function getSizeTier(lines) {
  if (lines < 10000) return "Small";
  if (lines < 100000) return "Medium";
  if (lines < 500000) return "Large";
  return "Monorepo";
}

export function renderCorpusExplorer(root, indexData, onSelectRepo) {
  const rawRepos = indexData.repos || [];
  // Pre-compute search keys & size tiers once to keep filter passes sub-millisecond
  const repos = rawRepos.map((r) => ({
    ...r,
    _searchKey: `${r.repo_id || ""} ${r.slug || ""}`.toLowerCase(),
    _sizeTier: getSizeTier(r.latest_source_lines || 0),
  }));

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

  let filteredRepos = [];
  let scatterCircles = null; // Map<slug, SVGCircleElement> built once

  root.innerHTML = `
    <header class="obs-header">
      <h1>Browse all ${repos.length.toLocaleString()} ships</h1>
      <p>Search and compare every repository in the ${formatQuarter(indexData.quarter) || "current"} index. Select any row or dot to inspect its history.</p>
    </header>

    <div class="explorer-controls">
      <input type="text" id="exp-search" class="explorer-search" placeholder="Filter by owner/repo" />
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
          <h2 class="obs-card-title">Do larger repositories hold older code?</h2>
          <p class="obs-card-sub">How does codebase size (log source lines, X) relate to average line lifespan in years (Y)? Click any dot to inspect.</p>
        </div>
      </div>
      <div class="obs-chart-legend" style="margin-bottom:8px">
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${THEME.era.pre_2018}"></span>Pre-2018</span>
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${THEME.era["2018_2022"]}"></span>2018–2022</span>
        <span class="obs-legend-item"><span class="obs-legend-swatch" style="background:${THEME.era["2023_2026"]}"></span>2023–2026</span>
      </div>
      <div id="exp-scatter-chart"></div>
    </div>

    <div class="explorer-meta-row">
      <span id="exp-count" role="status" aria-live="polite"></span>
      <span id="exp-page-info"></span>
    </div>

    <div class="explorer-table-wrap">
      <table class="explorer-table">
        <thead>
          <tr>
            <th tabindex="0" role="button" aria-sort="none" data-sort="repo_id">Repository</th>
            <th tabindex="0" role="button" aria-sort="none" data-sort="primary_language">Language</th>
            <th tabindex="0" role="button" aria-sort="none" data-sort="era_cohort">Era</th>
            <th class="num" tabindex="0" role="button" aria-sort="descending" data-sort="stargazer_count">Stars</th>
            <th class="num" tabindex="0" role="button" aria-sort="none" data-sort="latest_source_lines">Lines of code</th>
            <th class="num" tabindex="0" role="button" aria-sort="none" data-sort="latest_mean_age_years">Avg line lifespan</th>
            <th class="num" tabindex="0" role="button" aria-sort="none" data-sort="months_captured">Months</th>
            <th class="num" tabindex="0" role="button" aria-sort="none" data-sort="latest_ai_share">AI %</th>
            <th class="num" tabindex="0" role="button" aria-sort="none" data-sort="latest_bot_share">Bot %</th>
          </tr>
        </thead>
        <tbody id="exp-tbody"></tbody>
      </table>
    </div>

    <div class="explorer-pagination" id="exp-pagination">
      <button type="button" id="exp-prev" class="obs-mini-btn">← Prev</button>
      <span id="exp-page-num"></span>
      <button type="button" id="exp-next" class="obs-mini-btn">Next →</button>
    </div>
    <section class="submit-ship-cta" id="submit-ship-cta" aria-label="Request a repository">
          <div>
            <h2 class="submit-ship-title">Missing a repository?</h2>
            <p class="submit-ship-sub">Nominate any public GitHub repo via a quick issue for the next index update.</p>
          </div>
          <a
            href="https://github.com/Asifdotexe/theseus-dockyard/issues/new?template=submit-repo.yml&title=Repo+Request%3A+"
            target="_blank"
            rel="noopener noreferrer"
            class="submit-ship-btn"
          >
            Request on GitHub ↗
          </a>
      </section>
  `;

  const paginationEl = root.querySelector("#exp-pagination");
  const ctaEl = root.querySelector("#submit-ship-cta");
  const railSlot = document.getElementById("rail-cta-slot");
  if (ctaEl && railSlot && paginationEl && typeof window.matchMedia === "function") {
    const desktopMql = window.matchMedia("(min-width: 1200px)");
    const syncCtaPlacement = () => {
      if (desktopMql.matches) {
        if (ctaEl.parentElement !== railSlot) railSlot.appendChild(ctaEl);
      } else if (ctaEl.parentElement !== root) {
        paginationEl.insertAdjacentElement("afterend", ctaEl);
      }
    };
    syncCtaPlacement();
    desktopMql.addEventListener("change", syncCtaPlacement);
  }

  const searchEl = root.querySelector("#exp-search");
  const langEl = root.querySelector("#exp-lang");
  const eraEl = root.querySelector("#exp-era");
  const sizeEl = root.querySelector("#exp-size");
  const statusEl = root.querySelector("#exp-status");
  [langEl, eraEl, sizeEl, statusEl].forEach((el) => enhanceGlideSelect(el));
  const mapToggle = root.querySelector("#exp-map-toggle");
  const mapCard = root.querySelector("#exp-scatter-card");
  const tbody = root.querySelector("#exp-tbody");
  const countEl = root.querySelector("#exp-count");
  const pageInfoEl = root.querySelector("#exp-page-info");
  const pageNumEl = root.querySelector("#exp-page-num");
  const prevBtn = root.querySelector("#exp-prev");
  const nextBtn = root.querySelector("#exp-next");

  function filterAndSort() {
    const q = state.query.trim().toLowerCase();
    filteredRepos = repos.filter((r) => {
      if (q && !r._searchKey.includes(q)) return false;
      if (state.language && r.primary_language !== state.language) return false;
      if (state.era && r.era_cohort !== state.era) return false;
      if (state.size && r._sizeTier !== state.size) return false;
      if (state.status && r.scrape_status !== state.status) return false;
      return true;
    });

    const key = state.sortKey;
    const asc = state.sortDir === "asc";
    const isNum = typeof repos[0]?.[key] === "number";

    filteredRepos.sort((a, b) => {
      const va = a[key] ?? (isNum ? 0 : "");
      const vb = b[key] ?? (isNum ? 0 : "");
      if (isNum) return asc ? va - vb : vb - va;
      return asc
        ? String(va).localeCompare(String(vb))
        : String(vb).localeCompare(String(va));
    });
  }

  function renderPageAndScatter() {
    const totalPages = Math.max(1, Math.ceil(filteredRepos.length / PAGE_SIZE));
    if (state.page > totalPages) state.page = totalPages;

    const start = (state.page - 1) * PAGE_SIZE;
    const slice = filteredRepos.slice(start, start + PAGE_SIZE);

    countEl.textContent = `Showing ${filteredRepos.length.toLocaleString()} of ${repos.length.toLocaleString()} repositories`;
    pageInfoEl.textContent = `Sorted by ${state.sortKey} (${state.sortDir})`;
    pageNumEl.textContent = `Page ${state.page} of ${totalPages}`;
    prevBtn.disabled = state.page <= 1;
    nextBtn.disabled = state.page >= totalPages;

    tbody.innerHTML = slice.length
      ? slice
          .map(
            (r) => `
      <tr data-slug="${r.slug}">
        <td class="explorer-repo-name">${r.repo_id}</td>
        <td>${r.primary_language || "--"}</td>
        <td>${formatEraLabel(r.era_cohort) || "--"}</td>
        <td class="num">${(r.stargazer_count ?? 0).toLocaleString()}</td>
        <td class="num">${(r.latest_source_lines ?? 0).toLocaleString()}</td>
        <td class="num">${r.latest_mean_age_years != null ? r.latest_mean_age_years.toFixed(2) : "--"}</td>
        <td class="num">${r.months_captured ?? "--"}</td>
        <td class="num">${r.latest_ai_share != null ? r.latest_ai_share.toFixed(2) + "%" : "--"}</td>
        <td class="num">${r.latest_bot_share != null ? r.latest_bot_share.toFixed(2) + "%" : "--"}</td>
      </tr>`
          )
          .join("")
      : `<tr><td colspan="9" style="text-align:center;padding:28px 16px;color:var(--mist)">No repositories match the current filters. <button type="button" id="exp-reset-filters" class="obs-mini-btn" style="margin-left:8px">Reset filters</button></td></tr>`;

    if (state.showMap) {
      if (!scatterCircles) {
        scatterCircles = buildScatterMapOnce(
          root.querySelector("#exp-scatter-chart"),
          repos,
          onSelectRepo
        );
      }
      const visibleSlugs = new Set(filteredRepos.map((r) => r.slug));
      for (const [slug, circle] of scatterCircles.entries()) {
        circle.style.display = visibleSlugs.has(slug) ? "" : "none";
      }
    }
  }

  function update({ refilter = true } = {}) {
    const t0 = performance.now();
    if (refilter) filterAndSort();
    renderPageAndScatter();
    window.__exploreLastUpdateMs = Math.round((performance.now() - t0) * 100) / 100;
  }

  tbody.addEventListener("click", (e) => {
    if (e.target.closest("#exp-reset-filters")) {
      state.query = ""; state.language = ""; state.era = ""; state.size = ""; state.status = ""; state.page = 1;
      searchEl.value = "";
      [langEl, eraEl, sizeEl, statusEl].forEach((sel) => {
        sel.value = "";
        sel.dispatchEvent(new Event("change"));
      });
      update();
      return;
    }
    const tr = e.target.closest("tr[data-slug]");
    if (tr) onSelectRepo(tr.dataset.slug);
  });

  const headerEls = root.querySelectorAll(".explorer-table th[data-sort]");
  headerEls.forEach((th) => {
    const activateSort = () => {
      const key = th.dataset.sort;
      if (state.sortKey === key) {
        state.sortDir = state.sortDir === "asc" ? "desc" : "asc";
      } else {
        state.sortKey = key;
        state.sortDir = typeof repos[0]?.[key] === "number" ? "desc" : "asc";
      }
      headerEls.forEach((h) =>
        h.setAttribute(
          "aria-sort",
          h.dataset.sort === state.sortKey
            ? state.sortDir === "asc"
              ? "ascending"
              : "descending"
            : "none"
        )
      );
      state.page = 1;
      update({ refilter: true });
    };
    th.addEventListener("click", activateSort);
    th.addEventListener("keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        activateSort();
      }
    });
  });

  searchEl.addEventListener("input", () => { state.query = searchEl.value.trim(); state.page = 1; update(); });
  searchEl.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && searchEl.value) {
      e.preventDefault();
      searchEl.value = "";
      state.query = "";
      state.page = 1;
      update();
    }
  });
  langEl.addEventListener("change", () => { state.language = langEl.value; state.page = 1; update(); });
  eraEl.addEventListener("change", () => { state.era = eraEl.value; state.page = 1; update(); });
  sizeEl.addEventListener("change", () => { state.size = sizeEl.value; state.page = 1; update(); });
  statusEl.addEventListener("change", () => { state.status = statusEl.value; state.page = 1; update(); });

  prevBtn.addEventListener("click", () => {
    if (state.page > 1) { state.page--; update({ refilter: false }); }
  });
  nextBtn.addEventListener("click", () => {
    state.page++;
    update({ refilter: false });
  });

  mapToggle.addEventListener("click", () => {
    state.showMap = !state.showMap;
    mapToggle.classList.toggle("active", state.showMap);
    mapCard.classList.toggle("hidden", !state.showMap);
    if (state.showMap) update({ refilter: false });
  });

  update({ refilter: true });
  applyBlurText(root.querySelector("h1"));
  attachMagnet(root, ".submit-ship-btn");
}

function buildScatterMapOnce(container, allRepos, onSelectRepo) {
  const d3 = window.d3;
  const pts = allRepos.filter((r) => (r.latest_source_lines || 0) > 10 && r.latest_mean_age_years != null);
  container.innerHTML = "";
  const circleMap = new Map();
  if (!pts.length) return circleMap;

  const W = 900;
  const H = 360;
  const m = { top: 16, right: 24, bottom: 42, left: 66 };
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

  const eraColor = THEME.era;

  g.append("g").attr("class", "swd-grid").call(d3.axisLeft(y).ticks(5).tickSize(-iw).tickFormat(""));
  g.append("g").attr("class", "swd-grid").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5).tickSize(-ih).tickFormat(""));
  g.selectAll(".swd-grid path.domain").remove();
  g.selectAll(".swd-grid line").attr("stroke", "rgba(16, 27, 38, 0.08)").attr("stroke-dasharray", "2,3");

  g.append("g").attr("transform", `translate(0,${ih})`).call(d3.axisBottom(x).ticks(5, "~s"));
  g.append("g").call(d3.axisLeft(y).ticks(5));
  g.selectAll(".domain").attr("fill", "none").attr("stroke", "rgba(16, 27, 38, 0.2)").attr("stroke-width", 1);
  g.selectAll(".tick line").attr("stroke", "rgba(16, 27, 38, 0.15)");
  g.selectAll(".tick text").attr("fill", THEME.mist).attr("stroke", "none").style("font-family", "var(--font-mono)").style("font-size", "12px");

  g.append("text")
    .attr("x", iw / 2)
    .attr("y", ih + 34)
    .attr("text-anchor", "middle")
    .attr("fill", THEME.frost)
    .style("font-size", "12px")
    .text("Latest Source Lines (log scale)");

  g.append("text")
    .attr("class", "swd-y-label")
    .attr("transform", "rotate(-90)")
    .attr("x", -ih / 2)
    .attr("y", -46)
    .attr("text-anchor", "middle")
    .attr("fill", THEME.frost)
    .style("font-size", "12px")
    .text("Avg line lifespan (years)");

  g.selectAll("circle")
    .data(pts)
    .enter()
    .append("circle")
    .attr("cx", (d) => x(d.latest_source_lines))
    .attr("cy", (d) => y(d.latest_mean_age_years))
    .attr("r", (d) => rScale(d.stargazer_count || 0))
    .attr("fill", (d) => eraColor[d.era_cohort] || THEME.terracotta)
    .attr("fill-opacity", 0.65)
    .attr("stroke", THEME.limestone)
    .attr("stroke-width", 0.6)
    .style("cursor", "pointer")
    .each(function (d) {
      circleMap.set(d.slug, this);
    })
    .on("click", (_, d) => onSelectRepo(d.slug))
    .append("title")
    .text((d) => `${d.repo_id} (${d.primary_language}) · ${d.latest_source_lines.toLocaleString()} lines · ${d.latest_mean_age_years.toFixed(2)} yrs`);

  return circleMap;
}
