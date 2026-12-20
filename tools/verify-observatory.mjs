/**
 * verify-observatory.mjs
 * Exhaustive headless browser invariant & performance verification for #115.
 * Usage: node tools/verify-observatory.mjs [baseUrl]
 */

import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import assert from "node:assert/strict";

const BASE_URL = process.argv[2] || "http://127.0.0.1:8787";
const SCREENSHOT_DIR = process.env.SCREENSHOT_DIR || "";

// 0. Static CSS-slop check on public/style.css
const cssText = fs.readFileSync("public/style.css", "utf8");
const cssLines = cssText.split(/\r?\n/).length;
const slopMatches = cssText.match(/backdrop-filter|box-shadow|linear-gradient|radial-gradient/g) || [];
console.log(`public/style.css: ${cssLines} lines, ${slopMatches.length} slop primitives`);
assert.ok(cssLines < 1100, `Expected public/style.css < 1100 lines, got ${cssLines}`);
assert.equal(slopMatches.length, 0, `Found CSS slop primitives: ${slopMatches.join(", ")}`);

const CHROME_CANDIDATES = [
  "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
  "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe",
];

const executablePath = CHROME_CANDIDATES.find((p) => fs.existsSync(p));
if (!executablePath) {
  throw new Error("No local Chrome or Edge binary found.");
}

const require = createRequire(import.meta.url);
const pwEntry = process.env.NODE_PATH
  ? path.join(process.env.NODE_PATH, "playwright-core", "index.js")
  : "playwright-core";
const { chromium } = require(pwEntry);

async function assertCleanSvgGeometry(page, label) {
  const bad = await page.evaluate(() => {
    const attrs = ["d", "cx", "cy", "r", "x", "y", "width", "height"];
    const issues = [];
    document.querySelectorAll("svg").forEach((svg, idx) => {
      if (svg.closest(".hidden")) return;
      svg.querySelectorAll("path, circle, rect, line").forEach((el) => {
        for (const a of attrs) {
          const v = el.getAttribute(a);
          if (v && (/NaN|Infinity|undefined/.test(v))) {
            issues.push(`svg[${idx}] <${el.tagName} ${a}="${v.slice(0, 40)}">`);
          }
        }
      });
    });
    return issues;
  });
  assert.equal(bad.length, 0, `[${label}] Bad SVG geometry: ${bad.join("; ")}`);
}

const browser = await chromium.launch({
  executablePath,
  headless: true,
});

const consoleErrors = [];
const pageErrors = [];
const httpErrors = [];
const initialDataBytes = new Map();
let trackingInitial = true;

try {
  const context = await browser.newContext({ viewport: { width: 1280, height: 800 } });
  const page = await context.newPage();

  page.on("console", (msg) => {
    if (msg.type() === "error") consoleErrors.push(msg.text());
  });
  page.on("pageerror", (err) => pageErrors.push(err.message));
  page.on("response", async (res) => {
    if (res.status() >= 400) {
      httpErrors.push(`${res.status()} ${res.url()}`);
    }
    if (trackingInitial && res.url().includes("/data/observatory/") && res.status() === 200) {
      try {
        const buf = await res.body();
        initialDataBytes.set(res.url(), buf.length);
      } catch {}
    }
  });

  // 1. Load #global and measure initial blocking data payload
  await page.goto(`${BASE_URL}/#global`, { waitUntil: "networkidle" });
  await page.waitForSelector(".paradox-figures .paradox-val");
  await page.waitForSelector("#paradox-bar svg rect");
  trackingInitial = false;

  const kpiBoxes = await page.locator(".telemetry-stat").count();
  assert.equal(kpiBoxes, 0, `Expected 0 SaaS KPI boxes on #global, got ${kpiBoxes}`);

  // Exclude background idle-prefetched repos-index.json from initial #global blocking payload
  let blockingBytes = 0;
  for (const [url, bytes] of initialDataBytes.entries()) {
    if (!url.endsWith("/repos-index.json")) {
      blockingBytes += bytes;
    }
    console.log(`Initial data: ${url.split("/").pop()} = ${bytes.toLocaleString()} B`);
  }
  console.log(`#global blocking data total: ${blockingBytes.toLocaleString()} B`);
  assert.ok(blockingBytes < 120 * 1024, `Expected <120 KB blocking data, got ${blockingBytes}`);
  await assertCleanSvgGeometry(page, "global:paradox");

  // Exercise Paradox horizon toggle
  await page.click(`#paradox-horizon-toggle button[data-months="60"]`);
  await page.waitForSelector("#paradox-bar svg rect");
  await assertCleanSvgGeometry(page, "global:paradox:60m");

  // Drilldown 1: Survival
  await page.click("#drill-survival summary");
  await page.waitForSelector("#survival-chart svg path");
  for (const grp of ["era", "language", "bulk", "category"]) {
    await page.click(`#survival-group-toggle button[data-group="${grp}"]`);
    await page.waitForSelector("#survival-chart svg path");
    await assertCleanSvgGeometry(page, `global:survival:${grp}`);
  }

  // Drilldown 2: Ecosystems & Migrations
  await page.click("#drill-ecosystems summary");
  await page.waitForSelector("#lang-shifts-chart svg rect");
  await assertCleanSvgGeometry(page, "global:ecosystems");
  for (const eco of ["js", "rust", "go", "python"]) {
    await page.click(`#migration-eco-tabs button[data-eco="${eco}"]`);
    await page.waitForSelector("#migrations-chart svg path");
    await assertCleanSvgGeometry(page, `global:migrations:${eco}`);
  }

  // Drilldown 3: Bots & AI
  await page.click("#drill-ai summary");
  await page.waitForSelector("#ai-agents-chart svg rect");
  await assertCleanSvgGeometry(page, "global:ai");

  // Drilldown 4: Retention by size
  await page.click("#drill-retention summary");
  await page.waitForSelector("#retention-slope-chart svg line");
  await assertCleanSvgGeometry(page, "global:retention");

  // 2. #explore + <16ms filter/scatter check
  await page.click(`.obs-pill[data-route="explore"]`);
  await page.waitForSelector("#exp-tbody tr");
  await page.click("#exp-map-toggle");
  await page.waitForSelector("#exp-scatter-chart svg circle");
  await assertCleanSvgGeometry(page, "explore:scatter");

  const timings = [];
  await page.fill("#exp-search", "react");
  timings.push(await page.evaluate(() => window.__exploreLastUpdateMs));
  await page.selectOption("#exp-lang", "TypeScript");
  timings.push(await page.evaluate(() => window.__exploreLastUpdateMs));
  await page.selectOption("#exp-lang", "");
  await page.fill("#exp-search", "");
  timings.push(await page.evaluate(() => window.__exploreLastUpdateMs));

  const maxExploreMs = Math.max(...timings);
  console.log(`#explore update timings (ms): ${timings.join(", ")} (max ${maxExploreMs} ms)`);
  assert.ok(maxExploreMs < 16, `Expected #explore update <16 ms, got ${maxExploreMs} ms`);

  await page.click(`th[data-sort="latest_source_lines"]`);
  await page.click("#exp-next");
  await assertCleanSvgGeometry(page, "explore:filtered");

  // 3. #methodology + H1-H6 drawers
  await page.click(`.obs-pill[data-route="methodology"]`);
  await page.waitForSelector("#hyp-scorecard-chart svg rect");
  const barCount = await page.locator("#hyp-scorecard-chart svg rect").count();
  assert.equal(barCount, 6, `Expected 6 H1-H6 bars, got ${barCount}`);
  await assertCleanSvgGeometry(page, "methodology");

  for (let i = 1; i <= 6; i++) {
    await page.click(`#hyp-drawer-H${i} summary`);
    const isOpen = await page.locator(`#hyp-drawer-H${i}`).evaluate((el) => el.open);
    assert.equal(isOpen, true, `Expected H${i} drawer to open`);
  }

  // 4. Cmd/Ctrl+K jump -> #repo/0xAX__linux-insides + Phase 4 invariants & edge cases
  await page.keyboard.press("Control+k");
  await page.waitForSelector("#repo-jump-modal:not(.hidden)");
  await page.fill("#cmdk-input", "0xAX/linux-insides");
  await page.waitForSelector("#cmdk-results .cmdk-item");
  await page.keyboard.press("Enter");
  await page.waitForSelector("#screen-repo:not(.hidden)");
  await page.waitForSelector("#main-chart path.layer");
  await page.waitForSelector("#activity-strip rect.act-bar");
  await assertCleanSvgGeometry(page, "repo:0xAX__linux-insides");

  // Exercise scrubber across #main-chart and check <16ms Temporal HUD update
  const box = await page.locator("#main-chart").boundingBox();
  await page.mouse.move(box.x + box.width * 0.35, box.y + box.height * 0.5);
  await page.waitForTimeout(50);
  const hudDateMid = await page.locator("#hud-date").textContent();
  const scrubMs = await page.evaluate(() => window.__repoScrubLastMs ?? 0);
  console.log(`Scrubber mid-point date=${hudDateMid}, HUD update=${scrubMs} ms`);
  assert.ok(scrubMs < 16, `Expected scrubber HUD update <16 ms, got ${scrubMs} ms`);

  // Exercise Core Sample layer isolation
  await page.locator("#main-chart path.layer").first().click({ force: true });
  await page.waitForSelector("#core-sample-pill:not(.hidden)");
  await page.click("#core-sample-pill");
  await page.waitForSelector("#core-sample-pill", { state: "hidden" });

  // Exercise Chrono / Identity / Log toggles
  await page.click(`#viz-mode-toggle button[data-mode="identity"]`);
  await page.waitForSelector("#main-chart path.layer");
  await assertCleanSvgGeometry(page, "repo:identity");
  await page.click(`#scale-toggle button[data-scale="log"]`);
  await page.waitForSelector("#main-chart path.layer");
  await assertCleanSvgGeometry(page, "repo:log");
  await page.click(`#viz-mode-toggle button[data-mode="chronological"]`);
  await page.click(`#scale-toggle button[data-scale="linear"]`);

  // Stratified edge-case repos: 337-month, 1-snapshot, 0-fossil, 0-dep
  const edgeCases = [
    ["max-timeline", "openssl__openssl"],
    ["1-snapshot", "666ghj__BettaFish"],
    ["0-fossil", "apache__opendal"],
    ["0-dep", "3b1b__videos"],
  ];
  for (const [label, slug] of edgeCases) {
    await page.goto(`${BASE_URL}/#repo/${slug}`, { waitUntil: "networkidle" });
    await page.waitForSelector("#main-chart path.layer");
    await assertCleanSvgGeometry(page, `repo:${label}:${slug}`);
    console.log(`Verified edge-case repo [${label}]: ${slug}`);
  }

  // 5. Phase 5: 3-viewport overflow + keyboard a11y + prefers-reduced-motion matrix
  const viewports = [
    ["desktop", 1440, 900],
    ["tablet", 768, 1024],
    ["mobile", 375, 812],
  ];
  const routes = ["#global", "#explore", "#methodology", "#repo/0xAX__linux-insides"];

  for (const [vpName, w, h] of viewports) {
    await page.setViewportSize({ width: w, height: h });
    for (const route of routes) {
      await page.goto(`${BASE_URL}/${route}`, { waitUntil: "networkidle" });
      await page.waitForTimeout(100);
      const overflow = await page.evaluate(() => ({
        scrollW: document.documentElement.scrollWidth,
        innerW: window.innerWidth,
      }));
      assert.ok(
        overflow.scrollW <= overflow.innerW,
        `[${vpName} ${w}x${h}] Horizontal overflow on ${route}: scrollWidth=${overflow.scrollW} > innerWidth=${overflow.innerW}`
      );
      await assertCleanSvgGeometry(page, `${vpName}:${route}`);
      if (SCREENSHOT_DIR && (vpName === "desktop" || vpName === "mobile")) {
        fs.mkdirSync(SCREENSHOT_DIR, { recursive: true });
        const safeName = route.replace(/[^a-z0-9]+/gi, "_").replace(/^_|_$/g, "");
        await page.screenshot({ path: path.join(SCREENSHOT_DIR, `${vpName}_${safeName}.png`) });
      }
    }
    console.log(`Verified 0px horizontal overflow across all 4 routes at ${vpName} (${w}x${h})`);
  }

  // Keyboard a11y: Cmd/Ctrl+K Escape focus-restore + #explore th Enter sort
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.goto(`${BASE_URL}/#explore`, { waitUntil: "networkidle" });
  await page.waitForSelector("#exp-tbody tr");
  const th = page.locator(`.explorer-table th[data-sort="repo_id"]`);
  await th.focus();
  await page.keyboard.press("Enter");
  assert.equal(await th.getAttribute("aria-sort"), "ascending", "Expected aria-sort=ascending on Enter");

  await page.focus("#cmdk-trigger");
  await page.keyboard.press("Control+k");
  await page.waitForSelector("#repo-jump-modal:not(.hidden)");
  await page.keyboard.press("Escape");
  await page.waitForSelector("#repo-jump-modal", { state: "hidden" });
  const activeId = await page.evaluate(() => document.activeElement?.id);
  assert.equal(activeId, "cmdk-trigger", `Expected focus restored to cmdk-trigger, got ${activeId}`);

  // Reduced-motion context check
  const rmCtx = await browser.newContext({ viewport: { width: 1280, height: 800 }, reducedMotion: "reduce" });
  const rmPage = await rmCtx.newPage();
  await rmPage.goto(`${BASE_URL}/#global`, { waitUntil: "networkidle" });
  const rmOk = await rmPage.evaluate(() => {
    const matches = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    const dur = parseFloat(getComputedStyle(document.querySelector(".obs-pill")).transitionDuration || "0");
    return matches && dur <= 0.001;
  });
  assert.equal(rmOk, true, "Expected prefers-reduced-motion: reduce to cap transitionDuration <= 0.001s");
  await rmCtx.close();
  console.log("Verified keyboard navigation, aria-sort, focus restore, and prefers-reduced-motion.");

  assert.equal(consoleErrors.length, 0, `Console errors: ${consoleErrors.join(" | ")}`);
  assert.equal(pageErrors.length, 0, `Page errors: ${pageErrors.join(" | ")}`);
  assert.equal(httpErrors.length, 0, `HTTP errors: ${httpErrors.join(" | ")}`);

  console.log("ALL OBSERVATORY INVARIANTS PASSED (0 console/page/HTTP/SVG errors).");
} finally {
  await browser.close();
}
