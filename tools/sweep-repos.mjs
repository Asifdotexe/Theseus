/**
 * sweep-repos.mjs
 * Pure-JS invariant sweep across all 1,846 public/data/observatory/repos/*.json files.
 * Verifies processSnapshots() and computeSnapshotMetrics() produce 0 NaNs and 0 crashes.
 */

import fs from "node:fs";
import path from "node:path";
import assert from "node:assert/strict";
import { processSnapshots } from "../public/api.js";
import { computeSnapshotMetrics } from "../public/ui.js";

const REPOS_DIR = path.resolve("public/data/observatory/repos");
const files = fs.readdirSync(REPOS_DIR).filter((f) => f.endsWith(".json"));

let singleSnapSlug = null;
let noFossilSlug = null;
let noDepSlug = null;
let maxTlSlug = null;
let maxTlLen = 0;

const t0 = performance.now();
for (const file of files) {
  const slug = file.replace(/\.json$/, "");
  const raw = JSON.parse(fs.readFileSync(path.join(REPOS_DIR, file), "utf8"));
  const { currentData, years, points } = processSnapshots(raw.timeline || []);

  assert.ok(points.length > 0, `${slug}: empty points`);
  assert.ok(years.length > 0, `${slug}: empty years`);

  if (points.length === 1 && !singleSnapSlug) singleSnapSlug = slug;
  if (!(raw.fossils && raw.fossils.length) && !noFossilSlug) noFossilSlug = slug;
  if (!(raw.top_dependencies && raw.top_dependencies.length) && !noDepSlug) noDepSlug = slug;
  if (points.length > maxTlLen) {
    maxTlLen = points.length;
    maxTlSlug = slug;
  }

  for (const idx of [0, points.length - 1]) {
    const m = computeSnapshotMetrics(points, years, idx);
    assert.ok(m, `${slug}@${idx}: null metrics`);
    assert.ok(Number.isFinite(m.foundationPct), `${slug}@${idx}: NaN foundationPct`);
    assert.ok(Number.isFinite(m.meanAge), `${slug}@${idx}: NaN meanAge`);
    assert.ok(Number.isFinite(m.totalLines), `${slug}@${idx}: NaN totalLines`);
  }
}

const elapsed = Math.round(performance.now() - t0);
console.log(
  `Swept ${files.length} repos in ${elapsed} ms (0 NaNs, 0 crashes). Edge cases:`,
  JSON.stringify({ singleSnapSlug, noFossilSlug, noDepSlug, maxTlSlug, maxTlLen })
);
