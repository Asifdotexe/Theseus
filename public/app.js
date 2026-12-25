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
import { formatEraLabel } from "./theme.js";
import { renderCorpusExplorer } from "./explore.js";
import { renderGlobalObservatory } from "./global.js";
import { renderMethodology } from "./methodology.js";
import {
  attachLegendHandlers,
  attachRubberSegment,
  hideError,
  initAccordionGroup,
  initHelpTooltips,
  initSourceStack,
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
    this.initSources();
    initHelpTooltips();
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
    initAccordionGroup(document.getElementById("screen-repo"), ".obs-drilldown", {
      multiple: true,
      onFirstOpen: (_body, el) => {
        if (el.id === "repo-activity-drill" && this.points.length && this.chartRenderer.xScale) {
          this.chartRenderer.renderActivityStrip(this.points, this.chartRenderer.xScale, this.chartRenderer.chartWidth);
        }
      },
    });

    try {
      const [summaryData, telemetryData] = await Promise.all([
        fetchGlobalSummary(),
        fetchObservatoryTelemetry(),
      ]);
      this.indexData = summaryData;
      this.telemetryData = telemetryData;

      const totalRepos = summaryData.corpus_summary?.total_repos;
      const cmdkInput = document.getElementById("cmdk-input");
      if (cmdkInput && totalRepos) {
        cmdkInput.placeholder = `Search ${Number(totalRepos).toLocaleString()} repositories...`;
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
        globalRoot.innerHTML = `<div class="error-banner">Unable to load observatory data. Refresh the page or check your connection.</div>`;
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
    if (this.currentSlug === slug && this.points.length) {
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
      const { years, points } = processSnapshots(data.snapshots);

      this.years = years;
      this.points = points;
      this.fossils = data.fossils || {};
      this.currentSlug = slug;

      const meta = data.metadata || {};
      if (this.repoTitle) {
        const label = data.repo_id || slug;
        if (meta.url) {
          const link = document.createElement("a");
          link.href = meta.url;
          link.target = "_blank";
          link.rel = "noopener noreferrer";
          link.className = "repo-title-link";
          link.textContent = label;
          this.repoTitle.replaceChildren(link);
        } else {
          this.repoTitle.textContent = label;
        }
      }
      if (this.repoMetaBadge) {
        const spdx = meta.spdx_id && meta.spdx_id !== "NOASSERTION" ? meta.spdx_id : "";
        this.repoMetaBadge.textContent = [
          meta.primary_language || "Unknown",
          formatEraLabel(meta.era_cohort),
          `★ ${(meta.stargazer_count || 0).toLocaleString()}`,
          spdx,
        ].filter(Boolean).join(" · ");
      }
      if (this.repoSubtitle) {
        this.repoSubtitle.textContent = `Tracking ${points.length} monthly snapshots (${years[0] || "--"}–${years[years.length - 1] || "--"}).`;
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
      showError(this.chartError, `Unable to load snapshots for ${slug}. Select another repository or refresh to try again.`);
    } finally {
      if (!signal.aborted) {
        showLoading(this.loadingState, this.chartContainer, false);
      }
    }
  }

  renderChart() {
    if (!this.points || this.points.length === 0) {
      showError(this.chartError, "No monthly snapshots are available for this repository yet. Select another repository above.");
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
      if (this.points.length && !this.screens.repo.classList.contains("hidden")) {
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
      if (this.points.length) this.renderChart();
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
      if (this.points.length) this.renderChart();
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
        results.innerHTML = `<li class="cmdk-empty">No repositories match "${query}". Clear your search or try an owner, name, or language.</li>`;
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

  initSources() {
    const root = document.getElementById("source-stack-root");
    if (!root) return;
    const fillSvg = (d, vb = "0 0 24 24", w = 13) =>
      `<svg width="${w}" height="${w}" viewBox="${vb}" fill="currentColor" aria-hidden="true"><path d="${d}"/></svg>`;
    const portfolioFavicon = (bg) =>
      `<svg width="20" height="20" viewBox="0 0 32 32" fill="none" aria-hidden="true"><rect width="32" height="32" rx="16" fill="${bg}"/><text x="16" y="22.5" text-anchor="middle" font-family="system-ui, -apple-system, sans-serif" font-weight="700" font-size="18" fill="#ffffff" letter-spacing="-0.5">A.</text></svg>`;
    const zenodoMark = `<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 6h14L5 18h14"/></svg>`;
    initSourceStack(root, [
      {
        publisher: "GitHub",
        title: "theseus-dockyard",
        href: "https://github.com/Asifdotexe/theseus-dockyard",
        excerpt: "Rust & DuckDB blame pipeline that extracts per-line survival cohorts.",
        color: "#101b26",
        icon: fillSvg("M12 .297c-6.63 0-12 5.373-12 12 0 5.303 3.438 9.8 8.205 11.385.6.113.82-.258.82-.577 0-.285-.01-1.04-.015-2.04-3.338.724-4.042-1.61-4.042-1.61C4.422 18.07 3.633 17.7 3.633 17.7c-1.087-.744.084-.729.084-.729 1.205.084 1.838 1.236 1.838 1.236 1.07 1.835 2.809 1.305 3.495.998.108-.776.417-1.305.76-1.605-2.665-.3-5.466-1.332-5.466-5.93 0-1.31.465-2.38 1.235-3.22-.135-.303-.54-1.523.105-3.176 0 0 1.005-.322 3.3 1.23.96-.267 1.98-.399 3-.405 1.02.006 2.04.138 3 .405 2.28-1.552 3.285-1.23 3.285-1.23.645 1.653.24 2.873.12 3.176.765.84 1.23 1.91 1.23 3.22 0 4.61-2.805 5.625-5.475 5.92.42.36.81 1.096.81 2.22 0 1.606-.015 2.896-.015 3.286 0 .315.21.69.825.57C20.565 22.092 24 17.592 24 12.297c0-6.627-5.373-12-12-12"),
      },
      {
        publisher: "Hugging Face",
        title: "theseus-warehouse",
        href: "https://huggingface.co/datasets/AsifSayyed/theseus-warehouse",
        excerpt: "Parquet tables for every tracked repository and survival cohort.",
        color: "#101b26",
        icon: `<span style="color:#ffd21e;display:grid;place-items:center">${fillSvg("M12.025 1.13c-5.77 0-10.449 4.647-10.449 10.378 0 1.112.178 2.181.503 3.185.064-.222.203-.444.416-.577a.96.96 0 0 1 .524-.15c.293 0 .584.124.84.284.278.173.48.408.71.694.226.282.458.611.684.951v-.014c.017-.324.106-.622.264-.874s.403-.487.762-.543c.3-.047.596.06.787.203s.31.313.4.467c.15.257.212.468.233.542.01.026.653 1.552 1.657 2.54.616.605 1.01 1.223 1.082 1.912.055.537-.096 1.059-.38 1.572.637.121 1.294.187 1.967.187.657 0 1.298-.063 1.921-.178-.287-.517-.44-1.041-.384-1.581.07-.69.465-1.307 1.081-1.913 1.004-.987 1.647-2.513 1.657-2.539.021-.074.083-.285.233-.542.09-.154.208-.323.4-.467a1.08 1.08 0 0 1 .787-.203c.359.056.604.29.762.543s.247.55.265.874v.015c.225-.34.457-.67.683-.952.23-.286.432-.52.71-.694.257-.16.547-.284.84-.285a.97.97 0 0 1 .524.151c.228.143.373.388.43.625l.006.04a10.3 10.3 0 0 0 .534-3.273c0-5.731-4.678-10.378-10.449-10.378M8.327 6.583a1.5 1.5 0 0 1 .713.174 1.487 1.487 0 0 1 .617 2.013c-.183.343-.762-.214-1.102-.094-.38.134-.532.914-.917.71a1.487 1.487 0 0 1 .69-2.803m7.486 0a1.487 1.487 0 0 1 .689 2.803c-.385.204-.536-.576-.916-.71-.34-.12-.92.437-1.103.094a1.487 1.487 0 0 1 .617-2.013 1.5 1.5 0 0 1 .713-.174m-10.68 1.55a.96.96 0 1 1 0 1.921.96.96 0 0 1 0-1.92m13.838 0a.96.96 0 1 1 0 1.92.96.96 0 0 1 0-1.92M8.489 11.458c.588.01 1.965 1.157 3.572 1.164 1.607-.007 2.984-1.155 3.572-1.164.196-.003.305.12.305.454 0 .886-.424 2.328-1.563 3.202-.22-.756-1.396-1.366-1.63-1.32q-.011.001-.02.006l-.044.026-.01.008-.03.024q-.018.017-.035.036l-.032.04a1 1 0 0 0-.058.09l-.014.025q-.049.088-.11.19a1 1 0 0 1-.083.116 1.2 1.2 0 0 1-.173.18q-.035.029-.075.058a1.3 1.3 0 0 1-.251-.243 1 1 0 0 1-.076-.107c-.124-.193-.177-.363-.337-.444-.034-.016-.104-.008-.2.022q-.094.03-.216.087-.06.028-.125.063l-.13.074q-.067.04-.136.086a3 3 0 0 0-.135.096 3 3 0 0 0-.26.219 2 2 0 0 0-.12.121 2 2 0 0 0-.106.128l-.002.002a2 2 0 0 0-.09.132l-.001.001a1.2 1.2 0 0 0-.105.212q-.013.036-.024.073c-1.139-.875-1.563-2.317-1.563-3.203 0-.334.109-.457.305-.454m.836 10.354c.824-1.19.766-2.082-.365-3.194-1.13-1.112-1.789-2.738-1.789-2.738s-.246-.945-.806-.858-.97 1.499.202 2.362c1.173.864-.233 1.45-.685.64-.45-.812-1.683-2.896-2.322-3.295s-1.089-.175-.938.647 2.822 2.813 2.562 3.244-1.176-.506-1.176-.506-2.866-2.567-3.49-1.898.473 1.23 2.037 2.16c1.564.932 1.686 1.178 1.464 1.53s-3.675-2.511-4-1.297c-.323 1.214 3.524 1.567 3.287 2.405-.238.839-2.71-1.587-3.216-.642-.506.946 3.49 2.056 3.522 2.064 1.29.33 4.568 1.028 5.713-.624m5.349 0c-.824-1.19-.766-2.082.365-3.194 1.13-1.112 1.789-2.738 1.789-2.738s.246-.945.806-.858.97 1.499-.202 2.362c-1.173.864.233 1.45.685.64.451-.812 1.683-2.896 2.322-3.295s1.089-.175.938.647-2.822 2.813-2.562 3.244 1.176-.506 1.176-.506 2.866-2.567 3.49-1.898-.473 1.23-2.037 2.16c-1.564.932-1.686 1.178-1.464 1.53s3.675-2.511 4-1.297c.323 1.214-3.524 1.567-3.287 2.405.238.839 2.71-1.587 3.216-.642.506.946-3.49 2.056-3.522 2.064-1.29.33-4.568 1.028-5.713-.624", "0 0 24 24", 18)}</span>`,
      },
      {
        publisher: "Zenodo",
        title: "Theseus Index Dataset",
        href: "https://doi.org/10.5281/zenodo.25393776",
        excerpt: "Archival DOI release of the complete Theseus Index dataset.",
        color: "#1f4a78",
        icon: zenodoMark,
      },
      {
        publisher: "Report",
        title: "Theseus Index Report",
        href: "https://sayyedasif.com/reports/theseus-index/",
        excerpt: "Annual findings, survival methodology, and empirical conclusions.",
        color: "#a83224",
        icon: portfolioFavicon("#a83224"),
      },
      {
        publisher: "Journal",
        title: "Theseus Journals",
        href: "https://sayyedasif.com/blogs/tags/theseus/",
        excerpt: "Field notes, essays, and deep dives on software longevity.",
        color: "#0e63ff",
        icon: portfolioFavicon("#0e63ff"),
      },
    ]);
  }
}

document.addEventListener("DOMContentLoaded", () => {
  new TheseusObservatory();
});
