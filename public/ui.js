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

  if (!deps || deps.length === 0) {
    container.innerHTML = `<p class="obs-card-sub">No declared manifest dependencies captured for this repository.</p>`;
    return;
  }

  const byEco = new Map();
  for (const d of deps) {
    const eco = d.ecosystem || "other";
    if (!byEco.has(eco)) byEco.set(eco, []);
    byEco.get(eco).push(d);
  }

  const sections = [];
  for (const [eco, list] of byEco.entries()) {
    const pills = list
      .map(
        (d) =>
          `<a href="#global" class="dep-pill ${d.dep_kind === "dev" ? "dev" : "runtime"}" title="${d.dep_kind || "runtime"} · ${d.version_spec || "*"}">${d.package} <span>${d.version_spec || ""}</span></a>`
      )
      .join("");
    sections.push(`
      <div class="dep-group">
        <div class="dep-eco-label">${eco} (${list.length})</div>
        <div class="dep-pills">${pills}</div>
      </div>
    `);
  }

  const aiNote = aiSummary
    ? `<div class="dep-ai-summary">Commits: ${(aiSummary.total_commits || 0).toLocaleString()} · AI: ${aiSummary.ai_share_pct ?? 0}% (${aiSummary.top_agent || "None"}) · Bots: ${aiSummary.bot_share_pct ?? 0}% · Conventional: ${aiSummary.conventional_pct ?? 0}%</div>`
    : "";

  container.innerHTML = `${aiNote}${sections.join("")}`;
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
