/**
 * ui.js - Temporal HUD, metrics calculations, tooltips, Relic Chamber,
 * Declared Dependencies, and legend interaction.
 */

import { geologicalColor } from "./chart.js";

/**
 * Pure calculation of per-snapshot metrics for the Temporal HUD & insight cards.
 *
 * @param {Array<object>} points
 * @param {Array<string>} years
 * @param {number} [index] - Defaults to latest snapshot (HEAD)
 * @returns {object|null}
 */
export function computeSnapshotMetrics(points, years, index = null) {
  if (!points || points.length === 0) return null;
  const idx =
    index == null ? points.length - 1 : Math.max(0, Math.min(points.length - 1, index));
  const snap = points[idx];
  const birthYear = years[0] || "--";

  let oldestSurviving = "--";
  for (const year of years) {
    if ((snap[year] || 0) > 0) {
      oldestSurviving = year;
      break;
    }
  }

  const totalLines = snap.total || 0;
  const foundationLines = birthYear !== "--" ? snap[birthYear] || 0 : 0;
  const foundationPct = totalLines > 0 ? (foundationLines / totalLines) * 100 : 0;

  const snapDate = new Date(snap.date);
  const currentYear = snapDate.getFullYear();

  let meanAge = snap.mean_age_years;
  if (meanAge == null || Number.isNaN(meanAge)) {
    if (totalLines > 0) {
      let totalAge = 0;
      for (const y of years) {
        const lines = snap[y] || 0;
        const age = Math.max(0, currentYear - parseInt(y, 10));
        totalAge += lines * age;
      }
      meanAge = totalAge / totalLines;
    } else {
      meanAge = 0;
    }
  }

  let peakYear = "--";
  let peakVal = 0;
  for (const y of years) {
    if (parseInt(y, 10) < currentYear) {
      const val = snap[y] || 0;
      if (val > peakVal) {
        peakVal = val;
        peakYear = y;
      }
    }
  }

  let maxDrop = 0;
  let dropDate = "--";
  if (birthYear !== "--" && points.length > 1) {
    for (let i = 1; i < points.length; i++) {
      const drop = (points[i - 1][birthYear] || 0) - (points[i][birthYear] || 0);
      if (drop > maxDrop) {
        maxDrop = drop;
        dropDate = new Date(points[i].date).toLocaleDateString("en-US", {
          month: "short",
          year: "numeric",
        });
      }
    }
  }

  return {
    index: idx,
    snapshotDate: snap.snapshot_date || snapDate.toISOString().slice(0, 7),
    birthYear,
    oldestSurviving,
    foundationPct,
    meanAge,
    totalLines,
    peakYear,
    dropDate,
    commitsInMonth: snap.commits_in_month ?? 0,
    aiCommits: snap.ai_commits ?? 0,
    botCommits: snap.bot_commits ?? 0,
    uniqueAuthors: snap.unique_authors_in_month ?? 0,
    isBulk: Boolean(snap.is_bulk_event_suspected),
  };
}

/**
 * Update both the Temporal HUD strip and the insight cards for a given snapshot index.
 */
export function updateTemporalHud(points, years, index = null) {
  const t0 = performance.now();
  const m = computeSnapshotMetrics(points, years, index);
  if (!m) return;

  const setText = (id, text) => {
    const el = document.getElementById(id);
    if (el) el.textContent = text;
  };

  setText("hud-date", m.snapshotDate);
  setText("hud-foundation", `${m.foundationPct.toFixed(1)}%`);
  setText("hud-age", `${m.meanAge.toFixed(1)} yrs`);
  setText("hud-lines", m.totalLines.toLocaleString());
  setText("hud-commits", m.commitsInMonth.toLocaleString());
  setText("hud-authors", m.uniqueAuthors.toLocaleString());
  setText("hud-automation", `${m.aiCommits} AI · ${m.botCommits} Bot`);

  const bulkEl = document.getElementById("hud-bulk-flag");
  if (bulkEl) bulkEl.classList.toggle("hidden", !m.isBulk);

  setText("birth-year", m.birthYear);
  setText("oldest-line", m.oldestSurviving);
  setText("percent-replaced", `${m.foundationPct.toFixed(1)}%`);
  setText("mean-code-age", `${m.meanAge.toFixed(1)} yrs`);
  setText("peak-year", m.peakYear);
  setText("transformation-date", m.dropDate);

  window.__repoScrubLastMs = Math.round((performance.now() - t0) * 100) / 100;
}

export function updateInsights(points, years) {
  updateTemporalHud(points, years, null);
}

/**
 * Tooltip management class handling content formatting and viewport clamping.
 */
export class TooltipManager {
  constructor(tooltipEl, canvasEl) {
    this.tooltip = tooltipEl;
    this.canvas = canvasEl;
  }

  show(point, x, y, years) {
    if (!this.tooltip || !point) return;
    this.tooltip.classList.remove("hidden");
    this.tooltip.setAttribute("role", "tooltip");

    const dateStr =
      point.snapshot_date ||
      (point.date instanceof Date ? point.date.toISOString().slice(0, 7) : String(point.date));

    const foundationYear = years[0];
    const foundationVal = point[foundationYear] || 0;
    const refactoredVal = Math.max(0, point.total - foundationVal);

    const pct = (val) =>
      point.total > 0 ? ((val / point.total) * 100).toFixed(1) + "%" : "0.0%";

    this.tooltip.innerHTML = `
      <div class="tooltip-header">${dateStr}${point.is_bulk_event_suspected ? ' <span style="color:var(--ember)">[Bulk]</span>' : ""}</div>
      <div class="tooltip-total">${point.total.toLocaleString()} lines</div>
      <div class="tooltip-breakdown">
        <div class="tooltip-row">
          <span class="color-dot" style="background:${geologicalColor(foundationYear, years)}"></span>
          <span class="tooltip-row-label">Foundation (${foundationYear})</span>
          <span class="tooltip-row-value">${foundationVal.toLocaleString()}</span>
          <span class="tooltip-row-pct">${pct(foundationVal)}</span>
        </div>
        <div class="tooltip-row">
          <span class="color-dot" style="background:#234066"></span>
          <span class="tooltip-row-label">Later Strata</span>
          <span class="tooltip-row-value">${refactoredVal.toLocaleString()}</span>
          <span class="tooltip-row-pct">${pct(refactoredVal)}</span>
        </div>
      </div>
    `;

    const tooltipWidth = this.tooltip.offsetWidth || 280;
    const tooltipHeight = this.tooltip.offsetHeight || 160;
    const svgRect = this.canvas.getBoundingClientRect();

    const targetY = y !== null ? y : 60;
    let left = x + 15;
    let top = targetY + 15;

    if (svgRect.left + left + tooltipWidth > window.innerWidth - 20) {
      left = Math.max(8, x - tooltipWidth - 15);
    }
    if (svgRect.top + top + tooltipHeight > window.innerHeight - 20) {
      top = Math.max(8, targetY - tooltipHeight - 15);
    }

    this.tooltip.style.left = `${left}px`;
    this.tooltip.style.top = `${top}px`;
  }

  hide() {
    if (this.tooltip) this.tooltip.classList.add("hidden");
  }
}

/**
 * Render Relic Chamber cards using fossils[] metadata + GitHub line links.
 */
export function renderFossils(fossils = {}, repoPath = null, fossilsList = []) {
  const genesis = fossils.genesis || {};
  const survivor = fossils.survivor || {};
  const emptyBanner = document.getElementById("fossils-empty");
  const grid = document.getElementById("fossil-grid");

  const hasAny = Boolean(genesis.file || survivor.file || (fossilsList && fossilsList.length));
  if (emptyBanner) emptyBanner.classList.toggle("hidden", hasAny);
  if (grid) grid.classList.toggle("hidden", !hasAny);
  if (!hasAny) return;

  const buildLink = (fossil) => {
    const display = fossil.file ? `${fossil.file}:${fossil.line ?? 1}` : "--";
    if (!fossil.file || !repoPath) return document.createTextNode(display);
    const linkCommit = fossil.view_commit || fossil.commit;
    if (!linkCommit) return document.createTextNode(display);

    const safeFile = fossil.file.split("/").map(encodeURIComponent).join("/");
    const safeCommit = encodeURIComponent(linkCommit);
    const safeLine = parseInt(fossil.line, 10) || 1;
    const a = document.createElement("a");
    a.href = `https://github.com/${repoPath}/blob/${safeCommit}/${safeFile}#L${safeLine}`;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    a.textContent = display;
    a.className = "fossil-link";
    return a;
  };

  const fillCard = (prefix, fossil) => {
    const yearEl = document.getElementById(`${prefix}-year`);
    if (yearEl) yearEl.textContent = fossil.year || "----";
    const fileEl = document.getElementById(`${prefix}-file`);
    if (fileEl) fileEl.replaceChildren(buildLink(fossil));
    const commitEl = document.getElementById(`${prefix}-commit`);
    if (commitEl) commitEl.textContent = fossil.commit ? `commit ${fossil.commit}` : "";
    const catEl = document.getElementById(`${prefix}-category`);
    if (catEl) catEl.textContent = fossil.category || fossil.file_category || "--";
    const contentEl = document.getElementById(`${prefix}-content`);
    if (contentEl) {
      contentEl.textContent = fossil.content
        ? fossil.content.trim()
        : fossil.file
          ? `${fossil.file} · line ${fossil.line ?? 1}`
          : "No fossil recorded";
    }
  };

  fillCard("genesis", genesis);
  fillCard("survivor", survivor);
}

/**
 * Render Declared Dependencies panel grouped by ecosystem and dep_kind.
 */
export function renderDependencies(deps = [], aiSummary = null) {
  const container = document.getElementById("repo-deps-body");
  if (!container) return;

  const hasDeps = Array.isArray(deps) && deps.length > 0;
  const clampPct = (v) => Math.max(0, Math.min(100, Number(v) || 0));
  const autoStrip = aiSummary
    ? `<div class="dep-auto-strip">
        <div class="dep-stat">
          <span class="dep-stat-label">Commits</span>
          <strong class="dep-stat-val">${(aiSummary.total_commits || 0).toLocaleString()}</strong>
          <span class="dep-stat-sub">analyzed history</span>
        </div>
        <div class="dep-stat">
          <span class="dep-stat-label">AI-Attributed</span>
          <strong class="dep-stat-val is-lapis">${aiSummary.ai_share_pct ?? 0}%</strong>
          <span class="dep-stat-bar"><span style="width:${clampPct(aiSummary.ai_share_pct)}%;background:var(--nebula)"></span></span>
          <span class="dep-stat-sub">${aiSummary.top_agent && aiSummary.top_agent !== "None" ? `Top: ${aiSummary.top_agent}` : "No trailer detected"}</span>
        </div>
        <div class="dep-stat">
          <span class="dep-stat-label">Bot Commits</span>
          <strong class="dep-stat-val">${aiSummary.bot_share_pct ?? 0}%</strong>
          <span class="dep-stat-bar"><span style="width:${clampPct(aiSummary.bot_share_pct)}%;background:var(--seafoam)"></span></span>
          <span class="dep-stat-sub">automated actors</span>
        </div>
        <div class="dep-stat">
          <span class="dep-stat-label">Conventional</span>
          <strong class="dep-stat-val">${aiSummary.conventional_pct ?? 0}%</strong>
          <span class="dep-stat-bar"><span style="width:${clampPct(aiSummary.conventional_pct)}%;background:var(--ember)"></span></span>
          <span class="dep-stat-sub">structured messages</span>
        </div>
      </div>`
    : "";

  if (!hasDeps) {
    container.innerHTML = `${autoStrip}<p class="obs-card-sub">No declared manifest dependencies captured for this repository.</p>`;
    return;
  }

  const runtimeCount = deps.filter((d) => d.dep_kind !== "dev").length;
  const devCount = deps.length - runtimeCount;
  const rtPct = Math.round((runtimeCount / deps.length) * 100);
  const rigBar = `<div class="dep-rig">
    <div class="dep-rig-meta">
      <span>Manifest Rigging · ${deps.length} declared</span>
      <span><strong style="color:var(--seafoam)">${runtimeCount} runtime</strong> · <strong style="color:var(--nebula)">${devCount} dev</strong></span>
    </div>
    <div class="dep-rig-track" aria-hidden="true">
      <span class="dep-rig-rt" style="width:${rtPct}%"></span>
      <span class="dep-rig-dev" style="width:${100 - rtPct}%"></span>
    </div>
  </div>`;

  const byEco = new Map();
  for (const d of deps) {
    const eco = d.ecosystem || "other";
    if (!byEco.has(eco)) byEco.set(eco, []);
    byEco.get(eco).push(d);
  }

  const sections = [];
  for (const [eco, list] of byEco.entries()) {
    const sorted = [...list].sort((a, b) => (a.dep_kind === "dev") - (b.dep_kind === "dev") || a.package.localeCompare(b.package));
    const items = sorted
      .map((d) => {
        const isDev = d.dep_kind === "dev";
        const ver = d.version_spec || "*";
        return `<a href="#global" class="dep-pill ${isDev ? "dev" : "runtime"}" title="${d.dep_kind || "runtime"} · ${ver}">
          <span class="dep-pkg">${d.package}</span>
          <span class="dep-ver">${ver}</span>
        </a>`;
      })
      .join("");
    sections.push(`
      <div class="dep-group">
        <div class="dep-eco-label"><span>${eco}</span><span class="dep-eco-count">${list.length}</span></div>
        <div class="dep-pills">${items}</div>
      </div>
    `);
  }

  container.innerHTML = `${autoStrip}${rigBar}${sections.join("")}`;
}

/**
 * Render the interactive collapsible legend using the Geological Aging Ramp.
 */
export function renderLegend(legendEl, years, vizMode) {
  if (!legendEl) return;
  legendEl.innerHTML = "";

  const items =
    vizMode === "identity"
      ? [
          { label: "Original Code", color: "#9e3b24" },
          { label: "Refactored", color: "#234066" },
        ]
      : years.map((y) => ({
          label: y,
          color: geologicalColor(y, years),
        }));

  const triggerText =
    vizMode === "identity"
      ? "Original + Refactored · 2 layers"
      : `${years[0] || "--"}–${years[years.length - 1] || "--"} · ${years.length} years`;

  const trigger = document.createElement("button");
  trigger.className = "legend-trigger";
  trigger.setAttribute("aria-expanded", "false");
  trigger.setAttribute("aria-label", `Legend: ${triggerText}. Hover or focus to expand.`);
  trigger.innerHTML = `${triggerText}<span class="legend-trigger-icon"></span>`;
  legendEl.appendChild(trigger);

  const panel = document.createElement("div");
  panel.className = "legend-panel";
  panel.setAttribute("role", "tooltip");
  legendEl.appendChild(panel);

  const d3 = window.d3;
  items.forEach((item) => {
    const el = document.createElement("div");
    el.className = "legend-item";
    el.innerHTML = `<span class="color-dot" style="background: ${item.color}"></span><span>${item.label}</span>`;

    el.onmouseenter = () => {
      if (!d3) return;
      const firstYear = years[0];
      d3.selectAll(".chart-area").style("opacity", 0.14);
      if (vizMode === "identity") {
        if (item.label === "Original Code") {
          d3.selectAll(`.chart-area[data-year='${firstYear}']`).style("opacity", 1);
        } else {
          d3.selectAll(".chart-area")
            .filter(function () {
              return d3.select(this).attr("data-year") !== firstYear;
            })
            .style("opacity", 1);
        }
      } else {
        d3.selectAll(`.chart-area[data-year='${item.label}']`).style("opacity", 1);
      }
    };
    el.onmouseleave = () => {
      if (d3) d3.selectAll(".chart-area").style("opacity", 1);
    };
    panel.appendChild(el);
  });
}

export function attachLegendHandlers(legendEl) {
  if (!legendEl || legendEl.dataset.legendInited) return;
  legendEl.dataset.legendInited = "true";
  const toggleExpanded = (expanded) => {
    const trigger = legendEl.querySelector(".legend-trigger");
    if (trigger) trigger.setAttribute("aria-expanded", String(expanded));
  };
  legendEl.addEventListener("mouseenter", () => toggleExpanded(true));
  legendEl.addEventListener("mouseleave", () => toggleExpanded(false));
  legendEl.addEventListener("focusin", (e) => {
    if (legendEl.contains(e.target)) toggleExpanded(true);
  });
  legendEl.addEventListener("focusout", (e) => {
    if (!legendEl.contains(e.relatedTarget)) toggleExpanded(false);
  });
}

export function showLoading(loadingEl, chartContainerEl, show) {
  if (show) {
    if (loadingEl) loadingEl.classList.remove("hidden");
    if (chartContainerEl) chartContainerEl.style.opacity = "0";
  } else {
    if (loadingEl) loadingEl.classList.add("hidden");
    if (chartContainerEl) {
      chartContainerEl.style.transition = "opacity 0.35s ease";
      chartContainerEl.style.opacity = "1";
    }
  }
}

export function showError(errorEl, msg) {
  if (errorEl) {
    errorEl.textContent = msg;
    errorEl.classList.remove("hidden");
  }
}

export function hideError(errorEl) {
  if (errorEl) errorEl.classList.add("hidden");
}

/**
 * Attach a zero-dependency rubber-segment sliding indicator to any segmented control.
 *
 * @param {HTMLElement|null} container
 * @returns {{sync: (animate?: boolean) => void}|null}
 */
export function attachRubberSegment(container) {
  if (!container) return null;
  container.classList.add("rubber-group");

  let ind = container.querySelector(":scope > .rubber-indicator");
  if (!ind) {
    ind = document.createElement("span");
    ind.className = "rubber-indicator";
    ind.setAttribute("aria-hidden", "true");
    container.prepend(ind);
  }

  const sync = (animate = true) => {
    const active = container.querySelector(".active");
    if (!active) {
      ind.style.opacity = "0";
      return;
    }
    if (!animate) ind.style.transition = "none";
    ind.style.opacity = "1";
    ind.style.width = `${active.offsetWidth}px`;
    ind.style.height = `${active.offsetHeight}px`;
    ind.style.transform = `translate3d(${active.offsetLeft}px, ${active.offsetTop}px, 0)`;
    if (!animate) {
      void ind.offsetWidth;
      ind.style.transition = "";
    }
  };

  container.addEventListener("click", () => requestAnimationFrame(() => sync(true)));
  if ("ResizeObserver" in window) {
    new ResizeObserver(() => sync(false)).observe(container);
  }
  document.fonts?.ready?.then(() => sync(false));
  requestAnimationFrame(() => sync(false));
  return { sync };
}

/**
 * Progressively enhance a native <select> with a tactile Glide Select menu.
 * Keeps the underlying <select> synced so native value & change listeners work.
 *
 * @param {HTMLSelectElement|null} selectEl
 */
export function enhanceGlideSelect(selectEl) {
  if (!selectEl || selectEl.dataset.glideEnhanced) return null;
  selectEl.dataset.glideEnhanced = "true";

  const wrapper = document.createElement("div");
  wrapper.className = "glide-select";
  selectEl.parentNode.insertBefore(wrapper, selectEl);
  selectEl.classList.add("visually-hidden");
  selectEl.tabIndex = -1;
  wrapper.appendChild(selectEl);

  const trigger = document.createElement("button");
  trigger.type = "button";
  trigger.className = "glide-trigger";
  trigger.setAttribute("aria-haspopup", "listbox");
  trigger.setAttribute("aria-expanded", "false");
  if (selectEl.getAttribute("aria-label")) {
    trigger.setAttribute("aria-label", selectEl.getAttribute("aria-label"));
  }

  const labelSpan = document.createElement("span");
  labelSpan.className = "glide-trigger-label";
  const caret = document.createElement("span");
  caret.className = "glide-caret";
  caret.setAttribute("aria-hidden", "true");
  caret.textContent = "▾";
  trigger.append(labelSpan, caret);
  wrapper.appendChild(trigger);

  const menu = document.createElement("ul");
  menu.className = "glide-menu hidden";
  menu.setAttribute("role", "listbox");
  const indicator = document.createElement("span");
  indicator.className = "glide-indicator";
  indicator.setAttribute("aria-hidden", "true");
  menu.appendChild(indicator);

  const optionEls = Array.from(selectEl.options).map((opt) => {
    const li = document.createElement("li");
    li.className = "glide-option";
    li.setAttribute("role", "option");
    li.dataset.value = opt.value;
    li.textContent = opt.textContent;
    li.tabIndex = -1;
    menu.appendChild(li);
    return li;
  });
  wrapper.appendChild(menu);

  let focusIdx = Math.max(0, selectEl.selectedIndex);

  const glideTo = (li, animate = true) => {
    if (!li) return;
    if (!animate) indicator.style.transition = "none";
    indicator.style.height = `${li.offsetHeight}px`;
    indicator.style.transform = `translate3d(0, ${li.offsetTop}px, 0)`;
    if (!animate) {
      void indicator.offsetHeight;
      indicator.style.transition = "";
    }
  };

  const syncFromSelect = () => {
    const idx = Math.max(0, selectEl.selectedIndex);
    focusIdx = idx;
    labelSpan.textContent = selectEl.options[idx]?.textContent || "";
    optionEls.forEach((li, i) => {
      const sel = i === idx;
      li.classList.toggle("active", sel);
      li.setAttribute("aria-selected", String(sel));
    });
  };

  const open = () => {
    menu.classList.remove("hidden");
    trigger.setAttribute("aria-expanded", "true");
    focusIdx = Math.max(0, selectEl.selectedIndex);
    requestAnimationFrame(() => {
      const active = optionEls[focusIdx];
      glideTo(active, false);
      active?.scrollIntoView({ block: "nearest" });
    });
  };

  const close = (restoreFocus = false) => {
    if (menu.classList.contains("hidden")) return;
    menu.classList.add("hidden");
    trigger.setAttribute("aria-expanded", "false");
    if (restoreFocus) trigger.focus();
  };

  const commit = (idx) => {
    const li = optionEls[idx];
    if (!li) return;
    selectEl.value = li.dataset.value;
    syncFromSelect();
    selectEl.dispatchEvent(new Event("change", { bubbles: true }));
    close(true);
  };

  trigger.addEventListener("click", () => {
    if (menu.classList.contains("hidden")) open();
    else close(true);
  });

  trigger.addEventListener("keydown", (e) => {
    if (["ArrowDown", "ArrowUp", "Enter", " "].includes(e.key)) {
      e.preventDefault();
      if (menu.classList.contains("hidden")) open();
      else if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        focusIdx = (focusIdx + (e.key === "ArrowDown" ? 1 : -1) + optionEls.length) % optionEls.length;
        glideTo(optionEls[focusIdx], true);
        optionEls[focusIdx]?.scrollIntoView({ block: "nearest" });
      } else if (e.key === "Enter") {
        commit(focusIdx);
      }
    } else if (e.key === "Escape") {
      close(true);
    }
  });

  menu.addEventListener("mousemove", (e) => {
    const li = e.target.closest(".glide-option");
    if (!li) return;
    const idx = optionEls.indexOf(li);
    if (idx >= 0) {
      focusIdx = idx;
      glideTo(li, true);
    }
  });

  menu.addEventListener("mouseleave", () => {
    glideTo(optionEls[Math.max(0, selectEl.selectedIndex)], true);
  });

  menu.addEventListener("click", (e) => {
    const li = e.target.closest(".glide-option");
    if (!li) return;
    const idx = optionEls.indexOf(li);
    if (idx >= 0) commit(idx);
  });

  document.addEventListener("click", (e) => {
    if (!wrapper.contains(e.target)) close(false);
  });

  selectEl.addEventListener("change", syncFromSelect);
  syncFromSelect();
  return { wrapper, trigger, menu };
}

/**
 * Vanilla port of ReactBits <SourceStack /> in Museum Limestone & Iron-Gall Ink.
 * Persistent DOM marks + staggered spring choreography + popLayout dual-slide crossfade.
 */
export function initSourceStack(container, sources, label = "Sources") {
  if (!container || !sources?.length) return null;
  let open = false;
  let index = 0;
  const count = sources.length;
  const limit = Math.min(3, count);
  const size = 24;
  const overlap = 8;
  const step = size - Math.min(size * 0.6, Math.max(0, overlap));
  const closedMarksW = size + step * (limit - 1);
  const reduced = () => window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches;
  const safeHref = (u) => (/^(?:https?:\/\/|\/(?!\/)|#|\.\.?\/)/i.test(String(u || "").trim()) ? u : "#");

  container.innerHTML = `
    <aside class="source-stack" data-open="false" aria-label="Source Material" style="--ss-size:${size}px;--ss-radius:20px;--ss-closed-w:${closedMarksW}px">
      <div class="source-stack__panel">
        <div class="source-stack__bar">
          <button type="button" class="source-stack__tap source-stack__toggle" aria-expanded="false" aria-controls="source-stack-clip" aria-label="${count} ${label}">
            <span class="source-stack__label" aria-hidden="true">${count} ${label}</span>
            <span class="source-stack__collapse" aria-hidden="true">
              <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m6 9 6 6 6-6"/></svg>
            </span>
          </button>
          <div class="source-stack__marks" role="group" aria-label="Sources"></div>
          <div class="source-stack__navigation" aria-hidden="true">
            <button type="button" class="source-stack__tap source-stack__arrow" data-nav="-1" aria-label="Previous source" tabindex="-1">
              <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m15 18-6-6 6-6"/></svg>
            </button>
            <button type="button" class="source-stack__tap source-stack__arrow" data-nav="1" aria-label="Next source" tabindex="-1">
              <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m9 18 6-6-6-6"/></svg>
            </button>
          </div>
        </div>
        <div id="source-stack-clip" class="source-stack__clip" aria-hidden="true">
          <div class="source-stack__body">
            <div class="source-stack__page">
              <a class="source-stack__card" href="${safeHref(sources[0].href)}" target="_blank" rel="noopener noreferrer" aria-live="polite" tabindex="-1"></a>
            </div>
          </div>
        </div>
      </div>
    </aside>`;

  const root = container.querySelector(".source-stack");
  const marksEl = root.querySelector(".source-stack__marks");
  const toggleBtn = root.querySelector(".source-stack__toggle");
  const navEl = root.querySelector(".source-stack__navigation");
  const navBtns = [...navEl.querySelectorAll(".source-stack__arrow")];
  const clipEl = root.querySelector(".source-stack__clip");
  const cardEl = root.querySelector(".source-stack__card");

  // Create persistent mark buttons once so CSS transforms/scales/opacity always interpolate
  const markBtns = sources.map((src, n) => {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "source-stack__tap source-stack__mark";
    btn.dataset.source = String(n);
    btn.setAttribute("aria-label", `${src.publisher}: ${src.title}`);
    btn.innerHTML = `<span class="source-stack__icon" style="background:${src.color}" aria-hidden="true">${src.icon}</span><span class="source-stack__active" aria-hidden="true"></span>`;
    marksEl.appendChild(btn);
    return btn;
  });

  const makeSlide = (n) => {
    const src = sources[n];
    const slide = document.createElement("span");
    slide.className = "source-stack__slide";
    slide.innerHTML = `
      <span class="source-stack__meta">
        <span class="source-stack__publisher"></span>
        <span class="source-stack__counter"></span>
      </span>
      <span class="source-stack__headline">
        <span class="source-stack__title"></span>
        <span class="source-stack__external" aria-hidden="true">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M7 17 17 7"/><path d="M7 7h10v10"/></svg>
        </span>
      </span>
      <span class="source-stack__excerpt"></span>`;
    slide.querySelector(".source-stack__publisher").textContent = src.publisher;
    slide.querySelector(".source-stack__counter").textContent = `${n + 1} / ${count}`;
    slide.querySelector(".source-stack__title").textContent = src.title;
    slide.querySelector(".source-stack__excerpt").textContent = src.excerpt;
    return slide;
  };

  const syncMarks = () => {
    const first = Math.max(0, Math.min(index - 1, count - limit));
    const last = first + limit - 1;
    markBtns.forEach((btn, n) => {
      const slot = n - first;
      const inWindow = slot >= 0 && slot < limit;
      const chosen = n === index;
      const clampedSlot = Math.max(0, Math.min(slot, limit - 1));
      const x = clampedSlot * (open ? size + 8 : step);
      const scale = !inWindow ? 0.72 : open && !chosen ? 0.9 : 1;
      const opacity = !inWindow ? 0 : open && !chosen ? 0.65 : 1;
      btn.style.transform = `translateX(${x}px) scale(${scale})`;
      btn.style.opacity = String(opacity);
      btn.style.zIndex = String(inWindow ? limit - clampedSlot : 0);
      btn.style.pointerEvents = open && inWindow ? "auto" : "none";
      btn.classList.toggle("is-active", chosen);
      btn.setAttribute("aria-pressed", String(chosen));
      btn.setAttribute("aria-hidden", String(!open || !inWindow));
      btn.tabIndex = open && chosen ? 0 : -1;
    });
  };

  const syncCard = (dir = 0) => {
    cardEl.href = safeHref(sources[index].href);
    const incoming = makeSlide(index);
    const prevSlides = [...cardEl.querySelectorAll(".source-stack__slide")];
    if (dir === 0 || reduced() || !incoming.animate || !prevSlides.length) {
      cardEl.replaceChildren(incoming);
      return;
    }
    prevSlides.forEach((old) => {
      old.style.pointerEvents = "none";
      const anim = old.animate(
        [{ opacity: 1, transform: "translateX(0)" }, { opacity: 0, transform: `translateX(${-dir * 22}px)` }],
        { duration: 125, easing: "ease-out", fill: "forwards" }
      );
      anim.onfinish = () => old.remove();
    });
    cardEl.appendChild(incoming);
    incoming.animate(
      [{ opacity: 0, transform: `translateX(${dir * 26}px)` }, { opacity: 1, transform: "translateX(0)" }],
      { duration: 340, easing: "cubic-bezier(0.22, 1, 0.36, 1)", fill: "both" }
    );
  };

  const setOpen = (next) => {
    open = Boolean(next);
    root.dataset.open = String(open);
    toggleBtn.setAttribute("aria-expanded", String(open));
    toggleBtn.setAttribute("aria-label", open ? "Collapse sources" : `${count} ${label}`);
    clipEl.setAttribute("aria-hidden", String(!open));
    navEl.setAttribute("aria-hidden", String(!open || count === 1));
    cardEl.tabIndex = open ? 0 : -1;
    navBtns.forEach((b) => { b.tabIndex = open && count > 1 ? 0 : -1; });
    syncMarks();
  };

  const select = (next, dir = 1, focusMark = false) => {
    const target = (count + next) % count;
    if (target === index) return;
    index = target;
    syncMarks();
    syncCard(dir);
    if (focusMark) markBtns[target]?.focus({ preventScroll: true });
  };

  toggleBtn.addEventListener("click", () => setOpen(!open));
  marksEl.addEventListener("click", (e) => {
    const btn = e.target.closest("[data-source]");
    if (!btn) return;
    if (!open) { setOpen(true); return; }
    const n = Number(btn.dataset.source);
    select(n, Math.sign(n - index) || 1);
  });
  navEl.addEventListener("click", (e) => {
    const btn = e.target.closest("[data-nav]");
    if (btn) select(index + Number(btn.dataset.nav), Number(btn.dataset.nav));
  });
  root.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && open) {
      e.preventDefault();
      setOpen(false);
      toggleBtn.focus();
      return;
    }
    if (!open || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(e.key)) return;
    e.preventDefault();
    const dir = e.key === "ArrowRight" || e.key === "End" ? 1 : -1;
    const next = e.key === "Home" ? 0 : e.key === "End" ? count - 1 : index + dir;
    select(next, dir, e.target.hasAttribute("data-source"));
  });
  document.addEventListener("pointerdown", (e) => {
    if (open && !root.contains(e.target)) setOpen(false);
  });

  syncMarks();
  syncCard(0);
  return { setOpen, select };
}

/**
 * Vanilla ES6 + WebGL2 port of ReactBits <GooeyNav /> for Aegean water erosion
 * on #paradox-horizon-toggle (zero React dependencies, 2D fallback included).
 */
export function initGooeyNav(container, {
  initialActiveIndex = 0,
  onChange,
  pillColor = "#234066",
  tints = ["#234066", "#385c8a", "#1a304d"],
  hoverColor = "rgba(35, 64, 102, 0.09)",
  animationTime = 560,
  particleCount = 15,
  timeVariance = 240,
  spread = 42,
  gooeyness = 0.55,
  wobble = 0.5,
  shadow = 0.16,
} = {}) {
  const buttons = [...container.querySelectorAll(".horizon-btn")];
  if (!buttons.length) return null;

  const MAX_DROPS = 32;
  const MAX_PILLS = 4;
  const MARGIN = 64;
  const parseRgb = (val) => {
    const m = /^#?([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(String(val).trim());
    if (m) {
      const hex = m[1].length === 3 ? m[1].replace(/./g, (d) => d + d) : m[1];
      return [0, 2, 4].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255).concat(1);
    }
    const rgba = /rgba?\(([^)]+)\)/i.exec(String(val));
    if (rgba) {
      const p = rgba[1].split(",").map((n) => parseFloat(n));
      return [p[0] / 255, p[1] / 255, p[2] / 255, p[3] ?? 1];
    }
    return [0.137, 0.251, 0.4, 1];
  };
  const clamp01 = (v) => Math.min(1, Math.max(0, v));
  const travelEase = (t) => { const x = clamp01(t); return x < 0.5 ? 4 * x * x * x : 1 - (-2 * x + 2) ** 3 / 2; };
  const bezier = (a, b, c, d, t) => { const u = 1 - t; return u * u * u * a + 3 * u * u * t * b + 3 * u * t * t * c + t * t * t * d; };
  const pillPath = (x, y, w, h) => {
    if (w <= 0.5 || h <= 0.5) return "";
    const r = Math.min(w, h) / 2;
    return `M${x + r},${y}H${x + w - r}A${r},${r} 0 0 1 ${x + w},${y + r}V${y + h - r}A${r},${r} 0 0 1 ${x + w - r},${y + h}H${x + r}A${r},${r} 0 0 1 ${x},${y + h - r}V${y + r}A${r},${r} 0 0 1 ${x + r},${y}Z`;
  };

  container.classList.add("gooey-nav", "gooey-nav--sm", "gooey-nav--framed");
  container.style.setProperty("--gn-pill", pillColor);
  container.style.setProperty("--gn-active-ink", "#fbf8f2");
  container.innerHTML = `
    <div class="gooey-nav__stage">
      <canvas class="gooey-nav__canvas" aria-hidden="true"></canvas>
      <span class="gooey-nav__fallback" aria-hidden="true"></span>
      <ul class="gooey-nav__list"></ul>
      <ul class="gooey-nav__list gooey-nav__list--active" aria-hidden="true"></ul>
    </div>`;

  const stage = container.querySelector(".gooey-nav__stage");
  const canvas = container.querySelector(".gooey-nav__canvas");
  const fallback = container.querySelector(".gooey-nav__fallback");
  const list = container.querySelector(".gooey-nav__list");
  const overlay = container.querySelector(".gooey-nav__list--active");

  buttons.forEach((btn, i) => {
    btn.classList.add("gooey-nav__link");
    const li = document.createElement("li");
    li.className = "gooey-nav__item";
    li.dataset.gooeyIndex = String(i);
    if (i === initialActiveIndex) li.setAttribute("data-active", "");
    li.appendChild(btn);
    list.appendChild(li);

    const ovLi = document.createElement("li");
    ovLi.className = "gooey-nav__item";
    const span = document.createElement("span");
    span.className = "gooey-nav__link";
    span.textContent = btn.textContent;
    ovLi.appendChild(span);
    overlay.appendChild(ovLi);
  });

  const VERTEX = `#version 300 es\nin vec2 aPosition;\nvoid main(){gl_Position=vec4(aPosition,0.0,1.0);}`;
  const FRAGMENT = `#version 300 es
precision highp float;
uniform vec2 uSize; uniform float uRatio;
uniform vec4 uPills[${MAX_PILLS}]; uniform vec4 uHover;
uniform vec4 uDrops[${MAX_DROPS}]; uniform vec2 uTails[${MAX_DROPS}]; uniform vec3 uTints[${MAX_DROPS}];
uniform int uCount; uniform float uSmooth; uniform vec3 uPill; uniform vec4 uHoverColor; uniform float uShadow;
out vec4 outColor;
float sdPill(vec2 p, vec4 box){vec2 e=max(box.zw,vec2(0.0));float r=min(e.x,e.y);vec2 q=abs(p-box.xy)-e+r;return length(max(q,0.0))+min(max(q.x,q.y),0.0)-r;}
float sdCapsule(vec2 p, vec2 a, vec2 b, float r){vec2 pa=p-a,ba=b-a;float h=clamp(dot(pa,ba)/max(dot(ba,ba),0.0001),0.0,1.0);return length(pa-ba*h)-r;}
vec4 blend(vec4 a, vec4 b, float k){float h=clamp(0.5+0.5*(b.w-a.w)/k,0.0,1.0);return vec4(mix(b.rgb,a.rgb,h),mix(b.w,a.w,h)-k*h*(1.0-h));}
vec4 field(vec2 p){
  vec4 shape=vec4(uPill,1e5);
  for(int i=0;i<${MAX_PILLS};i++){vec4 pl=uPills[i];if(pl.z<=0.0)continue;shape=blend(shape,vec4(uPill,sdPill(p,pl)),uSmooth);}
  for(int i=0;i<${MAX_DROPS};i++){if(i>=uCount)break;vec4 dr=uDrops[i];if(dr.z<=0.0)continue;float d=sdCapsule(p,dr.xy,dr.xy-uTails[i],dr.z);if(d>shape.w+uSmooth)continue;shape=blend(shape,vec4(uTints[i],d),uSmooth);}
  return shape;
}
void main(){
  vec2 p=vec2(gl_FragCoord.x,uSize.y*uRatio-gl_FragCoord.y)/uRatio;
  vec4 shape=field(p);float d=shape.w;float aa=max(fwidth(d),0.35);float body=clamp(0.5-d/aa,0.0,1.0);
  vec2 grad=vec2(dFdx(d),-dFdy(d));vec2 n=length(grad)>0.0001?normalize(grad):vec2(0.0,1.0);
  float rim=(1.0-smoothstep(0.0,1.6,-d))*max(0.0,-n.y)*0.28;
  vec3 fill=mix(shape.rgb,vec3(1.0),rim)*(1.0-0.06*max(0.0,n.y)*(1.0-smoothstep(0.0,6.0,-d)));
  float lifted=field(p-vec2(0.0,2.5)).w;
  float sh=(1.0-smoothstep(-3.0,8.0,lifted))*uShadow*(1.0-body);
  float hv=clamp(0.5-sdPill(p,uHover)/aa,0.0,1.0)*uHoverColor.a;
  vec4 c=vec4(0.0,0.0,0.0,sh);
  c=vec4(uHoverColor.rgb*hv,hv)+c*(1.0-hv);
  c=vec4(fill*body,body)+c*(1.0-body);
  outColor=c;
}`;

  const reduced = () => window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches;
  const gl = canvas.getContext("webgl2", { alpha: true, premultipliedAlpha: true, antialias: false });
  const buildGl = () => {
    if (!gl) return null;
    const comp = (type, src) => { const s = gl.createShader(type); gl.shaderSource(s, src); gl.compileShader(s); return s; };
    const prog = gl.createProgram();
    gl.attachShader(prog, comp(gl.VERTEX_SHADER, VERTEX));
    gl.attachShader(prog, comp(gl.FRAGMENT_SHADER, FRAGMENT));
    gl.linkProgram(prog);
    if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) { gl.deleteProgram(prog); return null; }
    const names = ["uSize", "uRatio", "uPills", "uHover", "uDrops", "uTails", "uTints", "uCount", "uSmooth", "uPill", "uHoverColor", "uShadow"];
    const uniforms = Object.fromEntries(names.map((n) => [n, gl.getUniformLocation(prog, n)]));
    const buffer = gl.createBuffer();
    gl.bindBuffer(gl.ARRAY_BUFFER, buffer);
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array([-1, -1, 1, -1, -1, 1, 1, 1]), gl.STATIC_DRAW);
    return { prog, uniforms, buffer, pos: gl.getAttribLocation(prog, "aPosition") };
  };
  const pipeline = buildGl();
  fallback.style.display = pipeline ? "none" : "block";
  canvas.style.display = pipeline ? "block" : "none";

  const pillRgb = parseRgb(pillColor);
  const tintRgbs = tints.map(parseRgb);
  const hoverRgb = parseRgb(hoverColor);
  const view = { width: 0, height: 0 };
  let rects = [];
  let target = -1;
  let current = initialActiveIndex;
  const pills = new Map();
  const drops = [];
  const hover = { x: 0, y: 0, w: 0, h: 0, alpha: 0, index: -1 };
  const pillData = new Float32Array(MAX_PILLS * 4);
  const dropData = new Float32Array(MAX_DROPS * 4);
  const tailData = new Float32Array(MAX_DROPS * 2);
  const tintData = new Float32Array(MAX_DROPS * 3);
  let raf = 0;
  let last = 0;

  const measure = () => {
    const box = stage.getBoundingClientRect();
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    view.width = box.width;
    view.height = box.height;
    const outerW = box.width + MARGIN * 2;
    const outerH = box.height + MARGIN * 2;
    Object.assign(canvas.style, { left: `${-MARGIN}px`, top: `${-MARGIN}px`, width: `${outerW}px`, height: `${outerH}px` });
    const cw = Math.max(1, Math.round(outerW * ratio));
    const ch = Math.max(1, Math.round(outerH * ratio));
    if (canvas.width !== cw || canvas.height !== ch) { canvas.width = cw; canvas.height = ch; }
    rects = [...list.children].map((item) => {
      const r = item.getBoundingClientRect();
      return { x: r.left - box.left, y: r.top - box.top, w: r.width, h: r.height };
    });
  };

  const trace = (boxes, blobs, smooth) => {
    const field = (x, y) => {
      let d = 1e5;
      const merge = (v) => { const h = clamp01(0.5 + (0.5 * (v - d)) / smooth); d = v + (d - v) * h - smooth * h * (1 - h); };
      for (const b of boxes) {
        const r = Math.min(b.hw, b.hh);
        const qx = Math.abs(x - b.cx) - b.hw + r;
        const qy = Math.abs(y - b.cy) - b.hh + r;
        merge(Math.hypot(Math.max(qx, 0), Math.max(qy, 0)) + Math.min(Math.max(qx, qy), 0) - r);
      }
      for (const bl of blobs) {
        const px = x - bl.x, py = y - bl.y, bx = -bl.tx, by = -bl.ty, span = bx * bx + by * by;
        const h = span > 0.0001 ? clamp01((px * bx + py * by) / span) : 0;
        const v = Math.hypot(px - bx * h, py - by * h) - bl.r;
        if (v <= d + smooth) merge(v);
      }
      return d;
    };
    const step = 2, parts = [];
    for (let y = 0; y < view.height; y += 1) {
      let prev = field(0, y + 0.5), start = prev < 0 ? 0 : null;
      for (let x = step; x <= view.width + step; x += step) {
        const v = field(Math.min(x, view.width), y + 0.5);
        if ((prev < 0) !== (v < 0)) {
          const cross = x - step + (step * prev) / (prev - v);
          if (v < 0) start = cross;
          else if (start !== null) { parts.push(`M${start.toFixed(1)},${y}H${cross.toFixed(1)}V${y + 1}H${start.toFixed(1)}Z`); start = null; }
        }
        prev = v;
      }
      if (start !== null) parts.push(`M${start.toFixed(1)},${y}H${view.width}V${y + 1}H${start.toFixed(1)}Z`);
    }
    return parts.join("");
  };

  const pillState = (idx) => {
    if (!pills.has(idx)) pills.set(idx, { mass: 0, scale: 0, velocity: 0, outgoing: 0 });
    return pills.get(idx);
  };
  const shapeBox = (idx, amount) => {
    const r = rects[idx];
    if (!r || amount <= 0.002) return null;
    const h = r.h * Math.min(1.08, 0.42 + 0.58 * Math.sqrt(Math.max(0, amount)));
    const w = Math.max(h, r.w * Math.max(0, amount) ** 0.75);
    return { x: r.x + r.w / 2 - w / 2, y: r.y + r.h / 2 - h / 2, w, h };
  };
  const planDrop = (drop, idx, now, fresh) => {
    const r = rects[idx];
    if (!r) return;
    const ex = r.x + r.w / 2 + (Math.random() - 0.5) * r.w * 0.45;
    const ey = r.y + r.h / 2 + (Math.random() - 0.5) * r.h * 0.2;
    const base = Math.max(0.15, animationTime / 1000);
    const variance = (Math.random() - 0.5) * (Math.max(0, timeVariance) / 1000);
    const duration = Math.max(0.15, base * (0.62 + Math.random() * 0.32) + variance * 0.6);
    const out = Math.random() * Math.PI * 2, into = Math.random() * Math.PI * 2;
    const burst = spread * (0.7 + Math.random() * 0.6), swing = spread * (0.55 + Math.random() * 0.55);
    const carry = Math.min(duration / 3, 0.12);
    drop.index = idx; drop.start = now; drop.duration = duration;
    drop.path = [drop.x, drop.y, fresh ? drop.x + Math.cos(out) * burst * 1.5 : drop.x + drop.vx * carry, fresh ? drop.y + Math.sin(out) * burst * 1.5 : drop.y + drop.vy * carry, ex + Math.cos(into) * swing * 1.4, ey + Math.sin(into) * swing * 1.4, ex, ey];
  };
  const emitDrops = (from, to, now) => {
    const src = pills.get(from), r = rects[from];
    if (!src || !r || !rects[to]) return;
    const avail = src.mass - src.outgoing;
    if (avail <= 0.002) return;
    const n = Math.min(MAX_DROPS - drops.length, Math.max(1, Math.round(particleCount * avail)));
    if (n <= 0) return;
    const win = Math.max(0.15, animationTime / 1000) * 0.16;
    for (let i = 0; i < n; i++) {
      const mass = avail / n;
      src.outgoing += mass;
      drops.push({
        x: r.x + r.w / 2 + (Math.random() - 0.5) * r.w * 0.6, y: r.y + r.h / 2 + (Math.random() - 0.5) * r.h * 0.3,
        vx: 0, vy: 0, mass, size: 0.8 + Math.random() * 0.4, given: 0, source: from, index: to,
        leave: now + Math.random() * win * 1000, emerged: 0, absorbed: 0, state: "waiting",
        tint: tintRgbs.length ? tintRgbs[Math.floor(Math.random() * tintRgbs.length)] : null,
      });
    }
  };

  const render = () => {
    const height = rects[target]?.h ?? rects[0]?.h ?? 30;
    const smooth = height * (0.18 + 0.5 * clamp01(gooeyness));
    const boxes = [], blobs = [];
    for (const [idx, st] of pills) {
      const b = shapeBox(idx, st.scale);
      if (b) boxes.push({ cx: b.x + b.w / 2, cy: b.y + b.h / 2, hw: b.w / 2, hh: b.h / 2 });
    }
    for (const d of drops) {
      if (d.state === "waiting") continue;
      const r = 0.26 * height * d.size * Math.min(d.emerged, 1 - d.absorbed);
      if (r <= 0.05) continue;
      const spd = Math.hypot(d.vx, d.vy), len = Math.min(r * 1.1, spd * 0.018);
      blobs.push({ x: d.x, y: d.y, r, tx: spd > 0.01 ? (d.vx / spd) * len : 0, ty: spd > 0.01 ? (d.vy / spd) * len : 0, tint: d.tint });
    }
    if (boxes.length === 1 && !blobs.length) {
      const b = boxes[0];
      overlay.style.clipPath = `path('${pillPath(b.cx - b.hw, b.cy - b.hh, b.hw * 2, b.hh * 2)}')`;
    } else {
      overlay.style.clipPath = `path('${trace(boxes, blobs, smooth) || "M0,0Z"}')`;
    }
    overlay.style.visibility = "visible";

    if (!pipeline || !gl) {
      const b = shapeBox(target, 1);
      if (b) { fallback.style.transform = `translate(${b.x.toFixed(2)}px,${b.y.toFixed(2)}px)`; fallback.style.width = `${b.w}px`; fallback.style.height = `${b.h}px`; }
      fallback.style.opacity = b ? "1" : "0";
      return;
    }
    let slot = 0;
    for (const b of boxes) { if (slot >= MAX_PILLS) break; pillData.set([b.cx + MARGIN, b.cy + MARGIN, b.hw, b.hh], slot * 4); slot++; }
    pillData.fill(0, slot * 4);
    let cnt = 0;
    for (const bl of blobs) {
      if (cnt >= MAX_DROPS) break;
      dropData.set([bl.x + MARGIN, bl.y + MARGIN, bl.r, 0], cnt * 4);
      tailData.set([bl.tx, bl.ty], cnt * 2);
      const t = bl.tint || pillRgb;
      tintData.set([t[0], t[1], t[2]], cnt * 3);
      cnt++;
    }
    const { prog, uniforms, buffer, pos } = pipeline;
    gl.viewport(0, 0, canvas.width, canvas.height);
    gl.clearColor(0, 0, 0, 0);
    gl.clear(gl.COLOR_BUFFER_BIT);
    gl.useProgram(prog);
    gl.bindBuffer(gl.ARRAY_BUFFER, buffer);
    gl.enableVertexAttribArray(pos);
    gl.vertexAttribPointer(pos, 2, gl.FLOAT, false, 0, 0);
    gl.uniform2f(uniforms.uSize, view.width + MARGIN * 2, view.height + MARGIN * 2);
    gl.uniform1f(uniforms.uRatio, canvas.width / Math.max(1, view.width + MARGIN * 2));
    gl.uniform4fv(uniforms.uPills, pillData);
    gl.uniform4f(uniforms.uHover, hover.x + MARGIN, hover.y + MARGIN, hover.w / 2, hover.h / 2);
    gl.uniform4fv(uniforms.uDrops, dropData);
    gl.uniform2fv(uniforms.uTails, tailData);
    gl.uniform3fv(uniforms.uTints, tintData);
    gl.uniform1i(uniforms.uCount, cnt);
    gl.uniform1f(uniforms.uSmooth, smooth);
    gl.uniform3f(uniforms.uPill, pillRgb[0], pillRgb[1], pillRgb[2]);
    gl.uniform4f(uniforms.uHoverColor, hoverRgb[0], hoverRgb[1], hoverRgb[2], hoverRgb[3] * hover.alpha);
    gl.uniform1f(uniforms.uShadow, shadow);
    gl.drawArrays(gl.TRIANGLE_STRIP, 0, 4);
  };

  const frame = (now) => {
    raf = 0;
    const dt = Math.min(0.05, (now - last) / 1000 || 0);
    last = now;
    const emergeT = 0.09, absorbT = 0.12;
    for (let i = drops.length - 1; i >= 0; i--) {
      const d = drops[i];
      if (d.state === "waiting") { if (now < d.leave) continue; d.state = "flying"; planDrop(d, d.index, now, true); }
      if (d.state === "flying") {
        d.emerged = Math.min(1, d.emerged + dt / emergeT);
        const src = pills.get(d.source);
        if (src && d.given < d.mass) {
          const st = Math.min(d.mass * (dt / emergeT), d.mass - d.given);
          src.mass = Math.max(0, src.mass - st); src.outgoing = Math.max(0, src.outgoing - st); d.given += st;
        }
        const t = clamp01((now - d.start) / 1000 / d.duration), e = travelEase(t), [x0, y0, x1, y1, x2, y2, x3, y3] = d.path;
        const x = bezier(x0, x1, x2, x3, e), y = bezier(y0, y1, y2, y3, e);
        if (dt > 0) { d.vx = (x - d.x) / dt; d.vy = (y - d.y) / dt; }
        d.x = x; d.y = y;
        if (t >= 1) d.state = "absorbing";
      }
      if (d.state === "absorbing") {
        const st = Math.min(1 - d.absorbed, dt / absorbT);
        d.absorbed += st; d.vx *= 0.8; d.vy *= 0.8;
        const host = pillState(d.index); host.mass = Math.min(1, host.mass + d.mass * st);
        if (d.absorbed >= 1) drops.splice(i, 1);
      }
    }
    const zeta = reduced() ? 1 : 1 - 0.72 * clamp01(wobble), omega = 26, steps = Math.max(1, Math.ceil(dt / (1 / 240))), h = dt / steps;
    for (const [idx, st] of pills) {
      for (let n = 0; n < steps; n++) {
        st.velocity += (omega * omega * (st.mass - st.scale) - 2 * zeta * omega * st.velocity) * h;
        st.scale += st.velocity * h;
      }
      if (idx !== target && st.mass <= 0.002 && st.outgoing <= 0.002 && Math.abs(st.scale) < 0.004) pills.delete(idx);
    }
    if (hover.index >= 0 && rects[hover.index]) {
      const r = rects[hover.index], k = 1 - Math.exp(-dt / 0.06);
      hover.x += (r.x + r.w / 2 - hover.x) * k; hover.y += (r.y + r.h / 2 - hover.y) * k;
      hover.w += (r.w - hover.w) * k; hover.h += (r.h - hover.h) * k;
    }
    const hoverGoal = hover.index >= 0 && hover.index !== target ? 1 : 0;
    hover.alpha += (hoverGoal - hover.alpha) * (1 - Math.exp(-dt / 0.08));
    render();
    const host = pills.get(target);
    const resting = drops.length === 0 && pills.size === 1 && host && Math.abs(host.mass - host.scale) < 0.0008 && Math.abs(host.velocity) < 0.004;
    const hr = rects[hover.index];
    const hovering = Math.abs(hoverGoal - hover.alpha) > 0.003 || (hr && Math.abs(hr.x + hr.w / 2 - hover.x) + Math.abs(hr.w - hover.w) > 0.1);
    if (!resting || hovering) raf = requestAnimationFrame(frame);
    else { host.mass = 1; host.scale = 1; host.velocity = 0; hover.alpha = hoverGoal; render(); }
  };
  const wake = () => { if (!raf) { last = performance.now(); raf = requestAnimationFrame(frame); } };
  const settle = (idx) => { pills.clear(); drops.length = 0; target = idx; const st = pillState(idx); st.mass = 1; st.scale = 1; st.velocity = 0; render(); };
  const go = (idx, animate = true) => {
    current = idx;
    [...list.children].forEach((li, i) => {
      li.toggleAttribute("data-active", i === idx);
      buttons[i].classList.toggle("active", i === idx);
      if (i === idx) buttons[i].setAttribute("aria-current", "page");
      else buttons[i].removeAttribute("aria-current");
    });
    if (idx === target) return;
    if (!rects[idx] || !animate || reduced() || target < 0) { settle(idx); return; }
    const now = performance.now();
    target = idx;
    pillState(idx);
    for (const d of drops) {
      d.index = idx;
      if (d.state === "flying") planDrop(d, idx, now, false);
      if (d.state === "absorbing") { d.state = "flying"; d.mass *= 1 - d.absorbed; d.absorbed = 0; planDrop(d, idx, now, false); }
    }
    for (const from of [...pills.keys()]) { if (from !== idx) emitDrops(from, idx, now); }
    wake();
  };

  list.addEventListener("click", (e) => {
    const li = e.target.closest("[data-gooey-index]");
    if (!li) return;
    const idx = Number(li.dataset.gooeyIndex);
    go(idx, true);
    onChange?.(idx, buttons[idx]);
  });
  list.addEventListener("pointerover", (e) => {
    const li = e.target.closest("[data-gooey-index]");
    if (!li) return;
    const idx = Number(li.dataset.gooeyIndex), r = rects[idx];
    if (!r) return;
    if (hover.alpha < 0.01) { hover.x = r.x + r.w / 2; hover.y = r.y + r.h / 2; hover.w = r.w; hover.h = r.h; }
    hover.index = idx; wake();
  });
  list.addEventListener("pointerleave", () => { hover.index = -1; wake(); });

  const ro = new ResizeObserver(() => { measure(); if (!drops.length) settle(target < 0 ? current : target); else render(); });
  ro.observe(stage); ro.observe(list);
  measure();
  settle(current);
  document.fonts?.ready.then(() => { measure(); if (!drops.length) settle(target); });

  return { go, isWebGL2: () => Boolean(pipeline) };
}

/**
 * Unified WAI-ARIA Accordion & smooth spring-grid disclosure for <details> items.
 * Supports multiple/single open, ArrowUp/ArrowDown/Home/End trigger navigation,
 * rotating hairline chevron, and deferred [open] cleanup on collapse.
 */
export function initSmoothDrilldown(detailsEl, onFirstOpen, onWillOpen) {
  const summary = detailsEl?.querySelector("summary");
  const body = detailsEl?.querySelector(".drill-body, .hyp-drawer-body");
  if (!summary || !body) return null;

  if (!summary.querySelector(".drill-chevron")) {
    const chev = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    chev.setAttribute("class", "drill-chevron");
    chev.setAttribute("width", "16");
    chev.setAttribute("height", "16");
    chev.setAttribute("viewBox", "0 0 24 24");
    chev.setAttribute("fill", "none");
    chev.setAttribute("stroke", "currentColor");
    chev.setAttribute("stroke-width", "1.9");
    chev.setAttribute("stroke-linecap", "round");
    chev.setAttribute("stroke-linejoin", "round");
    chev.setAttribute("aria-hidden", "true");
    chev.innerHTML = '<path d="m6 9 6 6 6-6"/>';
    summary.appendChild(chev);
  }

  let clip = detailsEl.querySelector(".drill-clip");
  if (!clip) {
    clip = document.createElement("div");
    clip.className = "drill-clip";
    clip.id = detailsEl.id ? `${detailsEl.id}-panel` : `acc-panel-${Math.random().toString(36).slice(2, 8)}`;
    clip.setAttribute("role", "region");
    const inner = document.createElement("div");
    inner.className = "drill-clip-inner";
    body.parentNode.insertBefore(clip, body);
    inner.appendChild(body);
    clip.appendChild(inner);
  }
  summary.setAttribute("aria-controls", clip.id);

  let rendered = false;
  let closeTimer = 0;
  const reduced = () => window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches;
  const renderOnce = () => {
    if (rendered) return;
    rendered = true;
    onFirstOpen?.(body, detailsEl);
  };

  detailsEl.dataset.state = detailsEl.open ? "open" : "closed";
  summary.setAttribute("aria-expanded", String(detailsEl.open));

  const openPanel = () => {
    onWillOpen?.(detailsEl);
    clearTimeout(closeTimer);
    renderOnce();
    if (reduced()) {
      detailsEl.open = true;
      detailsEl.dataset.state = "open";
      summary.setAttribute("aria-expanded", "true");
      return;
    }
    detailsEl.dataset.state = "closed";
    detailsEl.open = true;
    void clip.offsetHeight;
    requestAnimationFrame(() => {
      detailsEl.dataset.state = "open";
      summary.setAttribute("aria-expanded", "true");
    });
  };

  const closePanel = () => {
    clearTimeout(closeTimer);
    if (reduced()) {
      detailsEl.open = false;
      detailsEl.dataset.state = "closed";
      summary.setAttribute("aria-expanded", "false");
      return;
    }
    detailsEl.dataset.state = "closing";
    summary.setAttribute("aria-expanded", "false");
    const finish = () => {
      if (detailsEl.dataset.state !== "closing") return;
      detailsEl.open = false;
      detailsEl.dataset.state = "closed";
    };
    const onEnd = (e) => {
      if (e.target !== clip || e.propertyName !== "grid-template-rows") return;
      clip.removeEventListener("transitionend", onEnd);
      finish();
    };
    clip.addEventListener("transitionend", onEnd);
    closeTimer = setTimeout(() => {
      clip.removeEventListener("transitionend", onEnd);
      finish();
    }, 380);
  };

  summary.addEventListener("click", (e) => {
    e.preventDefault();
    if (!detailsEl.open || detailsEl.dataset.state === "closing") openPanel();
    else closePanel();
  });

  return { el: detailsEl, summary, openPanel, closePanel };
}

export function initAccordionGroup(root, selector, { multiple = true, onFirstOpen } = {}) {
  const els = [...(root?.querySelectorAll(selector) || [])];
  const controllers = [];
  const onWillOpen = multiple
    ? null
    : (activeEl) => controllers.forEach((c) => { if (c.el !== activeEl && c.el.open) c.closePanel(); });

  els.forEach((el) => {
    const ctrl = initSmoothDrilldown(el, onFirstOpen, onWillOpen);
    if (ctrl) controllers.push(ctrl);
  });

  controllers.forEach((ctrl, idx) => {
    ctrl.summary.addEventListener("keydown", (e) => {
      const keys = ["ArrowDown", "ArrowUp", "Home", "End"];
      if (!keys.includes(e.key)) return;
      e.preventDefault();
      const nextIdx =
        e.key === "Home" ? 0
          : e.key === "End" ? controllers.length - 1
            : e.key === "ArrowDown" ? (idx + 1) % controllers.length
              : (idx - 1 + controllers.length) % controllers.length;
      controllers[nextIdx]?.summary.focus();
    });
  });

  return {
    items: controllers,
    openById: (id) => controllers.find((c) => c.el.id === id)?.openPanel(),
  };
}

/**
 * Accessible hover/focus tooltips for [data-tooltip] elements (e.g., .insights-grid .help-icon).
 */
export function initHelpTooltips() {
  let tip = document.getElementById("help-tooltip");
  if (!tip) {
    tip = document.createElement("div");
    tip.id = "help-tooltip";
    tip.className = "obs-tooltip hidden";
    tip.setAttribute("role", "tooltip");
    document.body.appendChild(tip);
  }
  const show = (target) => {
    const text = target?.getAttribute("data-tooltip");
    if (!text) return;
    tip.textContent = text;
    tip.classList.remove("hidden");
    const r = target.getBoundingClientRect();
    const tw = tip.offsetWidth || 240;
    const th = tip.offsetHeight || 48;
    const left = Math.max(8, Math.min(r.left, window.innerWidth - tw - 12));
    const top = r.bottom + th + 12 > window.innerHeight ? Math.max(8, r.top - th - 8) : r.bottom + 8;
    tip.style.left = `${left}px`;
    tip.style.top = `${top}px`;
  };
  const hide = () => tip.classList.add("hidden");

  document.addEventListener("mouseover", (e) => { const t = e.target.closest("[data-tooltip]"); if (t) show(t); });
  document.addEventListener("mouseout", (e) => { if (e.target.closest("[data-tooltip]")) hide(); });
  document.addEventListener("focusin", (e) => { const t = e.target.closest("[data-tooltip]"); if (t) show(t); });
  document.addEventListener("focusout", (e) => { if (e.target.closest("[data-tooltip]")) hide(); });
  document.addEventListener("keydown", (e) => { if (e.key === "Escape") hide(); });
}
