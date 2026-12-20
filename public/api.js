/**
 * api.js - Observatory data fetching and snapshot normalization.
 */

let indexCache = null;
let globalSummaryCache = null;
let languagesCache = null;
let reposIndexCache = null;
let telemetryCache = null;

/**
 * Fetch and cache the lightweight global summary (<80 KB) for #global initial load.
 * @returns {Promise<object>}
 */
export async function fetchGlobalSummary() {
  if (globalSummaryCache) return globalSummaryCache;
  globalSummaryCache = fetch("data/observatory/global-summary.json").then((res) => {
    if (!res.ok) throw new Error(`HTTP ${res.status} loading global-summary.json`);
    return res.json();
  });
  return globalSummaryCache;
}

/**
 * Fetch and cache per-language survival curves (lazy-loaded on Top Languages toggle).
 * @returns {Promise<object>}
 */
export async function fetchLanguages() {
  if (languagesCache) return languagesCache;
  languagesCache = fetch("data/observatory/languages.json").then((res) => {
    if (!res.ok) throw new Error(`HTTP ${res.status} loading languages.json`);
    return res.json();
  });
  return languagesCache;
}

/**
 * Fetch and cache the 1,846-repo directory for #explore and Cmd/Ctrl+K.
 * @returns {Promise<object>}
 */
export async function fetchReposIndex() {
  if (reposIndexCache) return reposIndexCache;
  reposIndexCache = fetch("data/observatory/repos-index.json").then((res) => {
    if (!res.ok) throw new Error(`HTTP ${res.status} loading repos-index.json`);
    return res.json();
  });
  return reposIndexCache;
}

/**
 * Fetch and cache the full observatory index (fallback).
 * @returns {Promise<object>}
 */
export async function fetchObservatoryIndex() {
  if (indexCache) return indexCache;
  indexCache = fetch("data/observatory/index.json").then((res) => {
    if (!res.ok) throw new Error(`HTTP ${res.status} loading index.json`);
    return res.json();
  });
  return indexCache;
}

/**
 * Fetch and cache the global telemetry bundle (Wrapped metrics, migrations, AI/bot, H1-H6).
 * @returns {Promise<object>}
 */
export async function fetchObservatoryTelemetry() {
  if (telemetryCache) return telemetryCache;
  telemetryCache = fetch("data/observatory/telemetry.json").then((res) => {
    if (!res.ok) throw new Error(`HTTP ${res.status} loading telemetry.json`);
    return res.json();
  });
  return telemetryCache;
}

/**
 * Fetch per-repository timeline, strata, fossils, and dependencies.
 *
 * @param {string} slug - e.g. "0xAX__linux-insides"
 * @param {AbortSignal} [signal]
 * @returns {Promise<object>}
 */
export async function fetchObservatoryRepo(slug, signal) {
  const response = await fetch(`data/observatory/repos/${slug}.json`, { signal });
  if (!response.ok) {
    throw new Error(`HTTP ${response.status} loading repo ${slug}`);
  }
  const raw = await response.json();

  // Normalize fossils array into { genesis, survivor } for current UI compatibility
  // while keeping raw fossils array available as fossilsList.
  const fossilsObj = {};
  if (Array.isArray(raw.fossils)) {
    for (const f of raw.fossils) {
      if (f.fossil_type && !fossilsObj[f.fossil_type]) {
        fossilsObj[f.fossil_type] = {
          file: f.file_path,
          line: f.line_number,
          year: f.year,
          commit: f.commit_sha,
          category: f.file_category,
        };
      }
    }
  } else if (raw.fossils && typeof raw.fossils === "object") {
    Object.assign(fossilsObj, raw.fossils);
  }

  return {
    ...raw,
    snapshots: raw.timeline || raw.snapshots || [],
    fossils: fossilsObj,
    fossilsList: Array.isArray(raw.fossils) ? raw.fossils : [],
  };
}

/**
 * Clean, sort, and structure snapshot/timeline records into D3 stack-ready points.
 * Supports both `strata` (observatory schema) and `composition` (legacy schema).
 *
 * @param {Array<object>} rawSnapshots
 * @returns {{currentData: Array<object>, years: Array<string>, points: Array<object>}}
 */
export function processSnapshots(rawSnapshots) {
  if (!rawSnapshots || !Array.isArray(rawSnapshots)) {
    return { currentData: [], years: [], points: [] };
  }

  const currentData = rawSnapshots.filter((d) => {
    const ts = new Date(d.snapshot_date).getTime();
    return !isNaN(ts);
  });

  currentData.sort(
    (a, b) =>
      new Date(a.snapshot_date).getTime() - new Date(b.snapshot_date).getTime()
  );

  const yearSet = new Set();
  currentData.forEach((d) => {
    const strata = d.strata || d.composition;
    if (strata && typeof strata === "object") {
      Object.keys(strata).forEach((y) => yearSet.add(y));
    }
  });
  const years = Array.from(yearSet).sort();

  const points = currentData.map((d) => {
    const strata = d.strata || d.composition || {};
    const totalLines = Object.values(strata).reduce(
      (acc, val) => acc + (typeof val === "number" ? val : 0),
      0
    );
    const point = {
      date: new Date(d.snapshot_date),
      snapshot_date: d.snapshot_date,
      total: totalLines || d.total_lines || 0,
      mean_age_years: d.mean_age_years ?? null,
      commits_in_month: d.commits_in_month ?? 0,
      ai_commits: d.ai_commits ?? 0,
      bot_commits: d.bot_commits ?? 0,
      unique_authors_in_month: d.unique_authors_in_month ?? 0,
      is_bulk_event_suspected: Boolean(d.is_bulk_event_suspected),
    };
    years.forEach((year) => {
      point[year] = strata[year] || 0;
    });
    return point;
  });

  return { currentData, years, points };
}
