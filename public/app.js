/**
 * Ship of Theseus - Observatory Entry Point & Hash Router (ES6 Module)
 */

import {
  fetchGlobalSummary,
  fetchObservatoryRepo,
  fetchObservatoryTelemetry,
  fetchReposIndex,
  processSnapshots,
} from "./api.js";
import { ChartRenderer } from "./chart.js";
import { renderCorpusExplorer } from "./explore.js";
import { renderGlobalObservatory } from "./global.js";
import { renderMethodology } from "./methodology.js";
import {
  attachLegendHandlers,
  attachRubberSegment,
  hideError,
  renderDependencies,
  renderFossils,
  renderLegend,
  showError,
  showLoading,
  TooltipManager,
  updateInsights,
  updateTemporalHud,
} from "./ui.js";

class TheseusObservatory {
  constructor() {
    this.indexData = null;
    this.telemetryData = null;
    this.repos = [];
    this.featuredRepos = [];

    this.currentData = null;
    this.currentSlug = null;
    this.years = [];
    this.points = [];
    this.fossils = {};
    this.vizMode = "chronological";
    this.yScaleMode = "linear";

    this.renderedScreens = {
      global: false,
      explore: false,
      methodology: false,
    };

    // Screen elements
    this.screens = {
      global: document.getElementById("screen-global"),
      explore: document.getElementById("screen-explore"),
      repo: document.getElementById("screen-repo"),
      methodology: document.getElementById("screen-methodology"),
    };

    // Per-repo elements
    this.canvas = document.getElementById("main-chart");
    this.activityCanvas = document.getElementById("activity-strip");
    this.coreSamplePill = document.getElementById("core-sample-pill");
    this.coreSampleYear = document.getElementById("core-sample-year");
    this.tooltipEl = document.getElementById("tooltip");
    this.legend = document.getElementById("chart-legend");
    this.repoSelector = document.getElementById("repo-selector");
    this.repoTitle = document.getElementById("repo-title");
    this.repoSubtitle = document.getElementById("repo-subtitle");
    this.repoMetaBadge = document.getElementById("repo-meta-badge");
    this.repoDescription = document.getElementById("repo-description");
    this.vizToggle = document.getElementById("viz-mode-toggle");
    this.scaleToggle = document.getElementById("scale-toggle");
    this.loadingState = document.getElementById("chart-loading");
    this.chartContainer = document.getElementById("chart-container");
    this.chartError = document.getElementById("chart-error");

    this.reducedMotion = window.matchMedia(
      "(prefers-reduced-motion: reduce)"
    ).matches;
    this.animDuration = this.reducedMotion ? 0 : 800;

    this.abortController = null;
    this.resizeTimer = null;

    this.scrubRaf = null;
    this.pendingScrubIdx = null;
    this.tooltipManager = new TooltipManager(this.tooltipEl, this.canvas);
    this.chartRenderer = new ChartRenderer(this.canvas, {
      activityCanvas: this.activityCanvas,
      margin: { top: 10, right: 20, bottom: 50, left: 60 },
      onHover: (point, x, y, idx) => {
        this.tooltipManager.show(point, x, y, this.years);
        if (idx != null) {
          this.pendingScrubIdx = idx;
          if (!this.scrubRaf) {
            this.scrubRaf = requestAnimationFrame(() => {
              this.scrubRaf = null;
              if (this.pendingScrubIdx != null) {
                updateTemporalHud(this.points, this.years, this.pendingScrubIdx);
              }
            });
          }
        }
      },
      onLeave: () => {
        this.tooltipManager.hide();
        this.pendingScrubIdx = null;
        if (this.points.length) updateTemporalHud(this.points, this.years, null);
      },
      onIsolateChange: (year) => {
        if (!this.coreSamplePill) return;
        this.coreSamplePill.classList.toggle("hidden", !year);
        if (this.coreSampleYear && year) this.coreSampleYear.textContent = year;
      },
    });

    this.coreSamplePill?.addEventListener("click", () => {
      this.chartRenderer.setIsolatedYear(null);
    });

    this.init();
  }

  async ensureReposLoaded() {
    if (this.repos.length) return this.repos;
    const reposData = await fetchReposIndex();
    this.repos = reposData.repos || [];
    this.featuredRepos = [...this.repos]
      .sort((a, b) => (b.stargazer_count || 0) - (a.stargazer_count || 0))
      .slice(0, 6);
    this.renderFeaturedSelectors();
    return this.repos;
  }

  async init() {
    this.setupModeToggle();
    this.setupScaleToggle();
    this.setupCommandPalette();
    attachLegendHandlers(this.legend);
    this.navRubber = attachRubberSegment(document.querySelector(".obs-nav-pills"));
    this.modeRubber = attachRubberSegment(this.vizToggle);
    this.scaleRubber = attachRubberSegment(this.scaleToggle);
    this.repoRubber = attachRubberSegment(this.repoSelector);

    try {
      const [summaryData, telemetryData] = await Promise.all([
        fetchGlobalSummary(),
        fetchObservatoryTelemetry(),
      ]);
      this.indexData = summaryData;
      this.telemetryData = telemetryData;

      const totalRepos = summaryData.corpus_summary?.total_repos || 1846;
      const badge = document.getElementById("obs-dataset-badge");
      if (badge) {
        badge.textContent = `${summaryData.quarter || "2026_Q4"} · ${totalRepos.toLocaleString()} Repos`;
      }

      window.addEventListener("hashchange", () => this.handleRoute());
      await this.handleRoute();

      // Prefetch repos-index.json in background when browser is idle
      const prefetch = () => {
        this.ensureReposLoaded().catch(() => {});
      };
      if ("requestIdleCallback" in window) {
        window.requestIdleCallback(prefetch, { timeout: 2000 });
      } else {
        setTimeout(prefetch, 1000);
      }
    } catch (err) {
      console.error(err);
      const globalRoot = document.getElementById("global-root");
      if (globalRoot) {
        globalRoot.innerHTML = `<div class="error-banner">Failed to load observatory data: ${err.message}</div>`;
      }
    }

    window.addEventListener("resize", () => this.debouncedRender());
  }

  parseRoute() {
    const raw = (window.location.hash || "#global").slice(1);
    if (raw.startsWith("repo/")) {
      return { screen: "repo", slug: raw.slice(5) };
    }
    if (raw === "repo") {
      return {
        screen: "repo",
        slug: this.currentSlug || this.featuredRepos[0]?.slug || this.repos[0]?.slug || "0xAX__linux-insides",
      };
    }
    if (raw === "explore" || raw === "methodology" || raw === "global") {
      return { screen: raw, slug: null };
    }
    return { screen: "global", slug: null };
  }

  async handleRoute() {
    const { screen, slug } = this.parseRoute();

    Object.entries(this.screens).forEach(([key, el]) => {
      if (el) el.classList.toggle("hidden", key !== screen);
    });

    document.querySelectorAll(".obs-pill").forEach((pill) => {
      const active = pill.dataset.route === screen;
      pill.classList.toggle("active", active);
      pill.setAttribute("aria-selected", active ? "true" : "false");
    });
    this.navRubber?.sync(true);

    if (screen === "global" && !this.renderedScreens.global && this.indexData) {
      renderGlobalObservatory(
        document.getElementById("global-root"),
        this.indexData,
        this.telemetryData
      );
      this.renderedScreens.global = true;
    } else if (screen === "explore" && !this.renderedScreens.explore) {
      await this.ensureReposLoaded();
      renderCorpusExplorer(
        document.getElementById("explore-root"),
        { ...this.indexData, repos: this.repos },
        (selectedSlug) => {
          window.location.hash = `#repo/${selectedSlug}`;
        }
      );
      this.renderedScreens.explore = true;
    } else if (screen === "methodology" && !this.renderedScreens.methodology && this.telemetryData) {
      renderMethodology(
        document.getElementById("methodology-root"),
        this.telemetryData
      );
      this.renderedScreens.methodology = true;
    } else if (screen === "repo" && slug) {
      this.ensureReposLoaded().catch(() => {});
      this.loadRepo(slug);
    }

    window.scrollTo({ top: 0, behavior: "auto" });
  }

  renderFeaturedSelectors() {
    if (!this.repoSelector) return;
    this.repoSelector.innerHTML = "";
    this.featuredRepos.forEach((repo) => {
      const btn = document.createElement("button");
      btn.className = "repo-btn";
      btn.textContent = repo.repo_id.split("/")[1] || repo.repo_id;
      btn.dataset.slug = repo.slug;
      btn.onclick = () => {
        window.location.hash = `#repo/${repo.slug}`;
      };
      this.repoSelector.appendChild(btn);
    });
    this.repoRubber = attachRubberSegment(this.repoSelector);
  }

  updateActiveBtn(slug) {
    document.querySelectorAll(".repo-btn").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.slug === slug);
    });
    this.repoRubber?.sync(true);
  }

  async loadRepo(slug) {
    if (this.currentSlug === slug && this.currentData) {
      this.renderChart();
      return;
    }

    if (this.abortController) {
      this.abortController.abort();
    }
    this.abortController = new AbortController();
    const signal = this.abortController.signal;

    showLoading(this.loadingState, this.chartContainer, true);
    hideError(this.chartError);

    try {
      const data = await fetchObservatoryRepo(slug, signal);
      const { currentData, years, points } = processSnapshots(data.snapshots);

      this.currentData = currentData;
      this.years = years;
      this.points = points;
      this.fossils = data.fossils || {};
      this.currentSlug = slug;

      const meta = data.metadata || {};
      if (this.repoTitle) this.repoTitle.textContent = data.repo_id || slug;
      if (this.repoMetaBadge) {
        this.repoMetaBadge.textContent = `${meta.primary_language || "Unknown"} · ${meta.era_cohort || ""} · ★ ${(meta.stargazer_count || 0).toLocaleString()} · ${meta.spdx_id || ""}`;
      }
      if (this.repoSubtitle) {
        this.repoSubtitle.textContent = `Tracking ${currentData.length} monthly snapshots (${years[0] || "--"}–${years[years.length - 1] || "--"}).`;
      }
      if (this.repoDescription) {
        this.repoDescription.innerHTML = meta.url
          ? `<a href="${meta.url}" target="_blank" rel="noopener noreferrer" class="philosophy-link">${meta.url}</a>`
          : "";
      }

      this.updateActiveBtn(slug);
      this.renderChart();
      this.modeRubber?.sync(false);
      this.scaleRubber?.sync(false);
      updateInsights(this.points, this.years);
      renderFossils(this.fossils, data.repo_id, data.fossilsList);
      renderDependencies(data.top_dependencies, data.ai_summary);
    } catch (err) {
      if (err.name === "AbortError") return;
      console.error(err);
      showError(this.chartError, `Failed to load data for ${slug}`);
    } finally {
      if (!signal.aborted) {
        showLoading(this.loadingState, this.chartContainer, false);
      }
    }
  }

  renderChart() {
    if (!this.points || this.points.length === 0) {
      showError(this.chartError, "No snapshot data to display.");
      return;
    }

    this.chartRenderer.render({
      points: this.points,
      years: this.years,
      vizMode: this.vizMode,
      yScaleMode: this.yScaleMode,
      milestones: [],
      animDuration: this.animDuration,
      reducedMotion: this.reducedMotion,
    });

    renderLegend(this.legend, this.years, this.vizMode);
  }

  debouncedRender() {
    clearTimeout(this.resizeTimer);
    this.resizeTimer = setTimeout(() => {
      if (this.currentData && !this.screens.repo.classList.contains("hidden")) {
        this.renderChart();
      }
    }, 100);
  }

  setupModeToggle() {
    if (!this.vizToggle) return;
    this.vizToggle.addEventListener("click", (e) => {
      const btn = e.target.closest(".mode-btn");
      if (!btn || btn.classList.contains("active")) return;
      document.querySelectorAll(".mode-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      this.vizMode = btn.dataset.mode;
      if (this.currentData) this.renderChart();
    });
  }

  setupScaleToggle() {
    if (!this.scaleToggle) return;
    this.scaleToggle.addEventListener("click", (e) => {
      const btn = e.target.closest(".scale-btn");
      if (!btn || btn.classList.contains("active")) return;
      document.querySelectorAll(".scale-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      this.yScaleMode = btn.dataset.scale;
      if (this.currentData) this.renderChart();
    });
  }

  setupCommandPalette() {
    const modal = document.getElementById("repo-jump-modal");
    const trigger = document.getElementById("cmdk-trigger");
    const backdrop = document.getElementById("cmdk-backdrop");
    const closeBtn = document.getElementById("cmdk-close");
    const input = document.getElementById("cmdk-input");
    const results = document.getElementById("cmdk-results");
    const kbdHint = document.getElementById("cmdk-kbd-hint");

    if (kbdHint && /Mac|iPhone|iPad/i.test(navigator.platform)) {
      kbdHint.textContent = "⌘ K";
    }

    let activeIdx = 0;
    let matches = [];
    let lastFocused = null;

    const open = async () => {
      lastFocused = document.activeElement;
      modal.classList.remove("hidden");
      input.value = "";
      if (!this.repos.length) {
        results.innerHTML = `<li class="cmdk-empty">Loading repositories…</li>`;
        await this.ensureReposLoaded().catch(() => {});
      }
      renderList("");
      setTimeout(() => input.focus(), 10);
    };

    const close = () => {
      modal.classList.add("hidden");
      if (lastFocused && typeof lastFocused.focus === "function") {
        lastFocused.focus();
      }
    };

    const select = (slug) => {
      close();
      window.location.hash = `#repo/${slug}`;
    };

    const renderList = (query) => {
      const q = query.trim().toLowerCase();
      matches = (q
        ? this.repos.filter((r) => r.repo_id.toLowerCase().includes(q))
        : this.featuredRepos
      ).slice(0, 15);
      activeIdx = 0;

      if (!matches.length) {
        results.innerHTML = `<li class="cmdk-empty">No repositories match "${query}"</li>`;
        return;
      }

      results.innerHTML = matches
        .map(
          (r, i) => `
        <li class="cmdk-item ${i === 0 ? "active" : ""}" data-slug="${r.slug}" role="option">
          <span>${r.repo_id}</span>
          <span class="cmdk-item-meta">${r.primary_language || ""} · ★ ${(r.stargazer_count || 0).toLocaleString()}</span>
        </li>`
        )
        .join("");
    };

    trigger?.addEventListener("click", open);
    backdrop?.addEventListener("click", close);
    closeBtn?.addEventListener("click", close);

    input?.addEventListener("input", () => renderList(input.value));
    input?.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        close();
      } else if (e.key === "ArrowDown") {
        e.preventDefault();
        if (matches.length) activeIdx = (activeIdx + 1) % matches.length;
        updateHighlight();
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        if (matches.length) activeIdx = (activeIdx - 1 + matches.length) % matches.length;
        updateHighlight();
      } else if (e.key === "Enter" && matches[activeIdx]) {
        e.preventDefault();
        select(matches[activeIdx].slug);
      }
    });

    const updateHighlight = () => {
      results.querySelectorAll(".cmdk-item").forEach((el, i) => {
        el.classList.toggle("active", i === activeIdx);
      });
    };

    results?.addEventListener("click", (e) => {
      const li = e.target.closest(".cmdk-item[data-slug]");
      if (li) select(li.dataset.slug);
    });

    document.addEventListener("keydown", (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        if (modal.classList.contains("hidden")) open();
        else close();
      } else if (e.key === "Escape" && !modal.classList.contains("hidden")) {
        close();
      }
    });
  }
}

document.addEventListener("DOMContentLoaded", () => {
  new TheseusObservatory();
});
