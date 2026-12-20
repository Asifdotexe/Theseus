/**
 * split-observatory.mjs
 * Splits public/data/observatory/index.json into lightweight static slices
 * so #global loads <120 KB upfront while #explore and Top Languages lazy-load.
 */

import fs from "node:fs";
import path from "node:path";

const OBS_DIR = path.resolve("public/data/observatory");
const INDEX_PATH = path.join(OBS_DIR, "index.json");

function roundNum(val) {
  return typeof val === "number" && !Number.isInteger(val)
    ? Math.round(val * 10000) / 10000
    : val;
}

function trimCurveSeries(series) {
  if (!series || !Array.isArray(series.curve)) return series;
  return {
    ...series,
    half_life_months: roundNum(series.half_life_months),
    median_repo_half_life_months: roundNum(series.median_repo_half_life_months),
    survival_12m: roundNum(series.survival_12m),
    survival_24m: roundNum(series.survival_24m),
    curve: series.curve
      .filter((pt) => pt.age_months <= 120)
      .map((pt) => ({
        age_months: pt.age_months,
        survival: roundNum(pt.survival),
        median_survival: roundNum(pt.median_survival),
        n_cohorts: pt.n_cohorts,
      })),
  };
}

const raw = JSON.parse(fs.readFileSync(INDEX_PATH, "utf8"));

const macro = raw.macro_entropy || {};
const globalSummary = {
  quarter: raw.quarter,
  corpus_summary: raw.corpus_summary,
  macro_entropy: {
    overall_source: trimCurveSeries(macro.overall_source),
    pre_llm_vs_ai_era: Object.fromEntries(
      Object.entries(macro.pre_llm_vs_ai_era || {}).map(([k, v]) => [
        k,
        typeof v === "object" && v !== null && v.curve ? trimCurveSeries(v) : roundNum(v),
      ])
    ),
    bulk_sensitivity: Object.fromEntries(
      Object.entries(macro.bulk_sensitivity || {}).map(([k, v]) => [
        k,
        typeof v === "object" && v !== null && v.curve ? trimCurveSeries(v) : roundNum(v),
      ])
    ),
  },
  by_category: Object.fromEntries(
    Object.entries(raw.by_category || {}).map(([k, v]) => [k, trimCurveSeries(v)])
  ),
};

const languagesBundle = {
  by_language: Object.fromEntries(
    Object.entries(raw.by_language || {}).map(([k, v]) => [k, trimCurveSeries(v)])
  ),
};

const reposIndex = {
  quarter: raw.quarter,
  corpus_summary: raw.corpus_summary,
  repos: raw.repos || [],
};

const outFiles = [
  ["global-summary.json", globalSummary],
  ["languages.json", languagesBundle],
  ["repos-index.json", reposIndex],
];

for (const [name, data] of outFiles) {
  const outPath = path.join(OBS_DIR, name);
  const json = JSON.stringify(data);
  fs.writeFileSync(outPath, json, "utf8");
  console.log(`${name}: ${Buffer.byteLength(json).toLocaleString()} bytes`);
}
