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
import { mountDock } from "./dock.js";
import { mountBranchedMenu } from "./branched-menu.js";
import { mountSwipeToast } from "./swipe-toast.js";
import { animateContent, attachSpotlight } from "./reactbits.js";
import { renderCorpusExplorer } from "./explore.js";
import { renderStitchedObservatory } from "./global.js";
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
    this.setupMobileNotice();
    this.setupGithubStars();
    this.setupModeToggle();
    this.setupScaleToggle();
    this.setupDock();
    this.setupCommandPalette();
    attachLegendHandlers(this.legend);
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

      if (!window.location.hash && window.location.pathname && window.location.pathname !== "/" && window.location.pathname !== "/index.html") {
        window.history.replaceState(null, "", `/#${window.location.pathname}`);
      }

      await this.renderAllStitchedSections();
      this.setupLineSidebar();
      this.setupScrollSpy();

      window.addEventListener("popstate", () => this.handleRoute());
      window.addEventListener("hashchange", () => this.handleRoute());
      document.addEventListener("click", (e) => {
        const link = e.target.closest("a[data-nav]");
        if (!link || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
        const href = link.getAttribute("href");
        if (href && (href.startsWith("#/") || href.startsWith("/"))) {
          e.preventDefault();
          this.navigate(href.replace(/^#/, ""));
        }
      });
      await this.handleRoute({ initial: true });
    } catch (err) {
      console.error(err);
      const globalRoot = document.getElementById("global-root");
      if (globalRoot) {
        globalRoot.innerHTML = `<div class="error-banner">Unable to load observatory data. Refresh the page or check your connection.</div>`;
      }
    }

    window.addEventListener("resize", () => this.debouncedRender());
  }

  navigate(path) {
    const clean = path.startsWith("/") ? path : `/${path}`;
    const targetHash = `#${clean}`;
    if (window.location.hash !== targetHash) {
      window.location.hash = targetHash;
    } else {
      this.handleRoute();
    }
  }

  setupMobileNotice() {
    const toastRoot = document.getElementById("mobile-toast-root");
    if (!toastRoot) return;
    const KEY = "theseus_mobile_toast_v1";
    try {
      if (window.sessionStorage?.getItem(KEY) === "1") return;
    } catch (_) {}

    const saveDismiss = () => {
      try {
        window.sessionStorage?.setItem(KEY, "1");
      } catch (_) {}
    };

    const mql = window.matchMedia?.("(max-width: 1199px)");
    const showIfCompact = () => {
      if (mql && !mql.matches) return;
      try {
        if (window.sessionStorage?.getItem(KEY) === "1") return;
      } catch (_) {}
      if (toastRoot.childElementCount) return;
      mountSwipeToast(toastRoot, {
        title: "Best viewed on desktop",
        description: "Charts and the timeline index have more room on a larger screen.",
        actionLabel: "Got it",
        duration: 0,
        placement: "above-dock",
        mobileOnly: true,
        icon: `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="2" y="3" width="20" height="14" rx="2"/><path d="M8 21h8M12 17v4"/></svg>`,
        onClose: saveDismiss,
      });
    };

    showIfCompact();
    mql?.addEventListener("change", showIfCompact);
  }

  async setupGithubStars() {
    const countEl = document.getElementById("gh-star-count");
    const btnEl = document.getElementById("gh-star-btn");
    if (!countEl || !btnEl) return;
    const CACHE_KEY = "theseus_gh_stars_v1";
    const applyStars = (stars) => {
      if (typeof stars !== "number" || !Number.isFinite(stars)) return;
      countEl.textContent = stars.toLocaleString();
      countEl.classList.remove("hidden");
      btnEl.setAttribute("aria-label", `Star Asifdotexe/Theseus on GitHub (${stars.toLocaleString()} stars)`);
    };
    try {
      const cached = JSON.parse(window.sessionStorage?.getItem(CACHE_KEY) || "null");
      if (cached && Date.now() - cached.ts < 1800000) {
        applyStars(cached.stars);
        return;
      }
    } catch (_) {}
    try {
      const res = await fetch("https://api.github.com/repos/Asifdotexe/Theseus", {
        headers: { Accept: "application/vnd.github+json" },
      });
      if (!res.ok) return;
      const data = await res.json();
      if (typeof data.stargazers_count === "number") {
        applyStars(data.stargazers_count);
        try {
          window.sessionStorage?.setItem(CACHE_KEY, JSON.stringify({ stars: data.stargazers_count, ts: Date.now() }));
        } catch (_) {}
      }
    } catch (_) {}
  }

  setupDock() {
    const dockRoot = document.getElementById("theseus-dock-root");
    if (!dockRoot) return;
    const svg = (paths) =>
      `<svg width="1em" height="1em" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths}</svg>`;
    this.dock = mountDock(dockRoot, {
      baseItemSize: 46,
      magnification: 64,
      distance: 170,
      panelHeight: 62,
      gap: 8,
      items: [
        {
          route: "global",
          label: "The Paradox",
          active: true,
          icon: svg(`<path d="M3 16c4 3 14 3 18 0l-2 4H5l-2-4Z"/><path d="M12 4v12M12 4l6 8h-6"/>`),
          onClick: () => this.navigate("/global"),
        },
        {
          route: "survival",
          label: "Story Chapters",
          icon: svg(`<path d="M4 19.5v-15A2.5 2.5 0 0 1 6.5 2H20v20H6.5a2.5 2.5 0 0 1 0-5H20"/>`),
          onClick: () => this.navigate("/survival"),
          menu: [
            { label: "Α · Survival", onClick: () => this.navigate("/survival") },
            { label: "Β · Ecosystems", onClick: () => this.navigate("/ecosystems") },
            { label: "Γ · Bots & AI", onClick: () => this.navigate("/ai") },
            { label: "Δ · Size & Retention", onClick: () => this.navigate("/retention") },
          ],
        },
        {
          route: "explore",
          label: "Browse Ships",
          icon: svg(`<circle cx="12" cy="12" r="9"/><path d="M3.6 9h16.8M3.6 15h16.8M12 3a14 14 0 0 0 0 18M12 3a14 14 0 0 1 0 18"/>`),
          onClick: () => this.navigate("/explore"),
        },
        {
          route: "repo",
          label: "Inspect a Ship",
          icon: svg(`<path d="m12 2 10 5-10 5L2 7l10-5Z"/><path d="m2 12 10 5 10-5"/><path d="m2 17 10 5 10-5"/>`),
          onClick: () => this.navigate("/repo"),
        },
        {
          route: "methodology",
          label: "What We Proved",
          icon: svg(`<path d="M9 11l3 3L22 4"/><path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11"/>`),
          onClick: () => this.navigate("/methodology"),
        },
        { separator: true },
        {
          label: "Jump to Ship (Ctrl+K)",
          icon: svg(`<circle cx="11" cy="11" r="7"/><path d="m21 21-4.3-4.3"/>`),
          onClick: () => this.openCmdk?.(),
        },
      ],
    });
  }

  parseRoute() {
    const fromHash = window.location.hash ? window.location.hash.slice(1) : "";
    const rawPath = fromHash || window.location.pathname;
    const raw = rawPath.replace(/^\/+|\/+$/g, "") || "global";
    if (raw.startsWith("repo/")) {
      return { screen: "repo", chapter: null, slug: raw.slice(5) };
    }
    if (raw === "repo") {
      return {
        screen: "repo",
        chapter: null,
        slug: this.currentSlug || this.featuredRepos[0]?.slug || this.repos[0]?.slug || "0xAX__linux-insides",
      };
    }
    if (["global", "survival", "ecosystems", "ai", "retention"].includes(raw)) {
      return { screen: "global", chapter: raw, slug: null };
    }
    if (raw === "explore" || raw === "methodology") {
      return { screen: raw, chapter: null, slug: null };
    }
    return { screen: "global", chapter: "global", slug: null };
  }

  async renderAllStitchedSections() {
    renderStitchedObservatory(
      document.getElementById("global-root"),
      this.indexData,
      this.telemetryData
    );
    this.renderedScreens.global = true;

    await this.ensureReposLoaded();
    renderCorpusExplorer(
      document.getElementById("explore-root"),
      { ...this.indexData, repos: this.repos },
      (selectedSlug) => this.navigate(`/repo/${selectedSlug}`)
    );
    this.renderedScreens.explore = true;

    renderMethodology(
      document.getElementById("methodology-root"),
      this.telemetryData
    );
    this.renderedScreens.methodology = true;

    const defaultSlug = this.featuredRepos[0]?.slug || this.repos[0]?.slug || "0xAX__linux-insides";
    this.loadRepo(defaultSlug);

    ["#screen-explore", "#screen-repo", "#screen-methodology"].forEach((sel) => {
      animateContent(document.querySelector(sel), {
        distance: 48,
        duration: 0.75,
        ease: "power3.out",
        threshold: 0.08,
      });
    });
    window.ScrollTrigger?.refresh();
  }

  setupLineSidebar() {
    const rail = document.getElementById("line-sidebar-root");
    if (!rail) return;

    this.sectionItems = [
      { id: "sec-paradox", route: "/global", dockRoute: "global", label: "The Paradox", crumb: "The Paradox" },
      { id: "sec-survival", route: "/survival", dockRoute: "survival", label: "I · Survival", crumb: "Chapter I · Survival" },
      { id: "sec-ecosystems", route: "/ecosystems", dockRoute: "survival", label: "II · Ecosystems", crumb: "Chapter II · Ecosystems" },
      { id: "sec-ai", route: "/ai", dockRoute: "survival", label: "III · Bots & AI", crumb: "Chapter III · Bots & AI" },
      { id: "sec-retention", route: "/retention", dockRoute: "survival", label: "IV · Retention", crumb: "Chapter IV · Size & Retention" },
      { id: "screen-explore", route: "/explore", dockRoute: "explore", label: "Browse Ships", crumb: "Corpus Explorer" },
      { id: "screen-repo", route: "/repo", dockRoute: "repo", label: "Inspect a Ship", crumb: "Ship Observatory" },
      { id: "screen-methodology", route: "/methodology", dockRoute: "methodology", label: "Methodology", crumb: "Proof & Methodology" },
    ];

    this.branchTargets = [
      { value: "paradox-bar", targetId: "sec-paradox", sectionId: "sec-paradox", dockRoute: "global", crumb: "The Paradox" },
      { value: "surv-category", targetId: "survival-chart", sectionId: "sec-survival", dockRoute: "survival", crumb: "Chapter I · File type", survivalGroup: "category" },
      { value: "surv-era", targetId: "survival-chart", sectionId: "sec-survival", dockRoute: "survival", crumb: "Chapter I · Pre-LLM vs AI", survivalGroup: "era" },
      { value: "surv-language", targetId: "survival-chart", sectionId: "sec-survival", dockRoute: "survival", crumb: "Chapter I · Top languages", survivalGroup: "language" },
      { value: "surv-bulk", targetId: "survival-chart", sectionId: "sec-survival", dockRoute: "survival", crumb: "Chapter I · Bulk filter", survivalGroup: "bulk" },
      { value: "lang-shifts-chart", targetId: "lang-shifts-chart", sectionId: "sec-ecosystems", dockRoute: "survival", crumb: "Chapter II · Language shifts" },
      { value: "dep-bloat-chart", targetId: "dep-bloat-chart", sectionId: "sec-ecosystems", dockRoute: "survival", crumb: "Chapter II · Dependency bloat" },
      { value: "migrations-chart", targetId: "migrations-chart", sectionId: "sec-ecosystems", dockRoute: "survival", crumb: "Chapter II · Migrations" },
      { value: "ai-surge-chart", targetId: "ai-surge-chart", sectionId: "sec-ai", dockRoute: "survival", crumb: "Chapter III · AI surge" },
      { value: "bot-share-chart", targetId: "bot-share-chart", sectionId: "sec-ai", dockRoute: "survival", crumb: "Chapter III · Bot share" },
      { value: "ai-agents-chart", targetId: "ai-agents-chart", sectionId: "sec-ai", dockRoute: "survival", crumb: "Chapter III · AI agents" },
      { value: "ai-lang-era-chart", targetId: "ai-lang-era-chart", sectionId: "sec-ai", dockRoute: "survival", crumb: "Chapter III · Language & era" },
      { value: "ai-lang-year-chart", targetId: "ai-lang-year-chart", sectionId: "sec-ai", dockRoute: "survival", crumb: "Chapter III · AI commits" },
      { value: "ai-hygiene-chart", targetId: "ai-hygiene-chart", sectionId: "sec-ai", dockRoute: "survival", crumb: "Chapter III · Commit hygiene" },
      { value: "retention-slope-chart", targetId: "retention-slope-chart", sectionId: "sec-retention", dockRoute: "survival", crumb: "Chapter IV · Retention" },
      { value: "exp-scatter-chart", targetId: "exp-scatter-chart", sectionId: "screen-explore", dockRoute: "explore", crumb: "Corpus · Scatter map" },
      { value: "explore-root", targetId: "explore-root", sectionId: "screen-explore", dockRoute: "explore", crumb: "Corpus Explorer" },
      { value: "chart-container", targetId: "chart-container", sectionId: "screen-repo", dockRoute: "repo", crumb: "Ship · Streamgraph" },
      { value: "repo-activity-drill", targetId: "repo-activity-drill", sectionId: "screen-repo", dockRoute: "repo", crumb: "Ship · Activity" },
      { value: "repo-fossils-drill", targetId: "repo-fossils-drill", sectionId: "screen-repo", dockRoute: "repo", crumb: "Ship · Fossils" },
      { value: "repo-deps-panel", targetId: "repo-deps-panel", sectionId: "screen-repo", dockRoute: "repo", crumb: "Ship · Dependencies" },
      { value: "hyp-scorecard-chart", targetId: "hyp-scorecard-chart", sectionId: "screen-methodology", dockRoute: "methodology", crumb: "Methodology · H1–H6" },
      { value: "methodology-root", targetId: "methodology-root", sectionId: "screen-methodology", dockRoute: "methodology", crumb: "Proof & Methodology" },
    ];

    const menuItems = [
      { value: "paradox-bar", label: "The Paradox" },
      {
        label: "I · Survival",
        sectionId: "sec-survival",
        children: [
          { value: "surv-category", label: "By file category" },
          { value: "surv-era", label: "Pre-LLM vs. AI era" },
          { value: "surv-language", label: "Top languages" },
          { value: "surv-bulk", label: "Bulk-rewrite filter" },
        ],
      },
      {
        label: "II · Ecosystems",
        sectionId: "sec-ecosystems",
        children: [
          { value: "lang-shifts-chart", label: "Language share shifts" },
          { value: "dep-bloat-chart", label: "External packages / ship" },
          { value: "migrations-chart", label: "Tooling migrations" },
        ],
      },
      {
        label: "III · Bots & AI",
        sectionId: "sec-ai",
        children: [
          { value: "ai-surge-chart", label: "AI co-authored commits" },
          { value: "bot-share-chart", label: "Bot commit share" },
          { value: "ai-agents-chart", label: "AI agent distribution" },
          { value: "ai-lang-era-chart", label: "AI share by language" },
          { value: "ai-lang-year-chart", label: "AI commits by language" },
          { value: "ai-hygiene-chart", label: "Burstiness & hygiene" },
        ],
      },
      {
        label: "IV · Retention",
        sectionId: "sec-retention",
        children: [{ value: "retention-slope-chart", label: "1-year retention by tier" }],
      },
      {
        label: "Browse Ships",
        sectionId: "screen-explore",
        children: [
          { value: "exp-scatter-chart", label: "Corpus scatter map" },
          { value: "explore-root", label: "Ship directory" },
        ],
      },
      {
        label: "Inspect a Ship",
        sectionId: "screen-repo",
        children: [
          { value: "chart-container", label: "Survival streamgraph" },
          { value: "repo-activity-drill", label: "Monthly activity" },
          { value: "repo-fossils-drill", label: "Code fossils" },
          { value: "repo-deps-panel", label: "Dependencies & bots" },
        ],
      },
      {
        label: "Methodology",
        sectionId: "screen-methodology",
        children: [
          { value: "hyp-scorecard-chart", label: "H1–H6 scorecard" },
          { value: "methodology-root", label: "Definitions & open data" },
        ],
      },
    ];

    this.lineSidebar = mountBranchedMenu(rail, {
      items: menuItems,
      defaultOpen: [1],
      defaultActive: "paradox-bar",
      color: "#101b26",
      accentColor: "#a83224",
      lineColor: "#cfd9e0",
      width: 248,
      rowHeight: 32,
      indent: 34,
      trunk: 12,
      radius: 9,
      onSectionClick: (_index, item, isOpen) => {
        if (isOpen && item.sectionId) {
          document.getElementById(item.sectionId)?.scrollIntoView({ behavior: "smooth", block: "start" });
        }
      },
      onSelect: (value) => {
        const meta = this.branchTargets.find((t) => t.value === value);
        if (!meta) return;
        if (meta.survivalGroup) {
          const btn = document.querySelector(`#survival-group-toggle .obs-mini-btn[data-group="${meta.survivalGroup}"]`);
          btn?.click();
        }
        const el = document.getElementById(meta.targetId);
        if (el?.tagName === "DETAILS") el.open = true;
        el?.scrollIntoView({ behavior: "smooth", block: "start" });
      },
    });
  }

  setupScrollSpy() {
    if (!this.branchTargets?.length || !("IntersectionObserver" in window)) return;

    // Observe granular chart targets first, plus section headers as fallback
    const uniqueIds = Array.from(new Set(this.branchTargets.map((t) => t.targetId)));
    const observer = new IntersectionObserver(
      (entries) => {
        const visible = entries
          .filter((e) => e.isIntersecting)
          .sort((a, b) => Math.abs(a.boundingClientRect.top - 120) - Math.abs(b.boundingClientRect.top - 120));
        if (!visible.length) return;
        const hitId = visible[0].target.id;
        let meta = this.branchTargets.find((t) => t.targetId === hitId);
        if (hitId === "survival-chart") {
          const activeGroup = document.querySelector("#survival-group-toggle .obs-mini-btn.active")?.dataset.group || "category";
          meta = this.branchTargets.find((t) => t.survivalGroup === activeGroup) || meta;
        }
        if (!meta) return;
        this.lineSidebar?.setActive(meta.value, { autoExpand: true, accordion: true });
        this.dock?.setActiveRoute(meta.dockRoute);
      },
      { rootMargin: "-18% 0px -58% 0px", threshold: 0 }
    );
    uniqueIds.forEach((id) => {
      const el = document.getElementById(id);
      if (el) observer.observe(el);
    });
  }

  async handleRoute({ initial = false } = {}) {
    const { screen, chapter, slug } = this.parseRoute();

    const key = screen === "global" ? (chapter || "global") : screen;
    const sectionMap = {
      global: "sec-paradox",
      survival: "sec-survival",
      ecosystems: "sec-ecosystems",
      ai: "sec-ai",
      retention: "sec-retention",
      explore: "screen-explore",
      repo: "screen-repo",
      methodology: "screen-methodology",
    };

    const targetId = sectionMap[key] || "sec-paradox";
    const meta = (this.branchTargets || []).find((t) => t.sectionId === targetId);
    if (meta) {
      this.lineSidebar?.setActive(meta.value, { autoExpand: true, accordion: true });
      this.dock?.setActiveRoute(meta.dockRoute);
    }

    if (screen === "repo" && slug) {
      this.loadRepo(slug);
    }

    if (!(initial && key === "global")) {
      const targetEl = document.getElementById(targetId);
      targetEl?.scrollIntoView({ behavior: initial ? "auto" : "smooth", block: "start" });
    }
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
      attachSpotlight(document.getElementById("screen-repo"), ".obs-card");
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
      this.navigate(`/repo/${slug}`);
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

    this.openCmdk = open;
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
