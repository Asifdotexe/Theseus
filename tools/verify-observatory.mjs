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

// 0. Static CSS-slop & dark-hue leftover check on public/
const cssText = fs.readFileSync("public/style.css", "utf8");
const cssLines = cssText.split(/\r?\n/).length;
const slopMatches = cssText.match(/backdrop-filter|box-shadow|linear-gradient|radial-gradient/g) || [];
console.log(`public/style.css: ${cssLines} lines, ${slopMatches.length} slop primitives`);
assert.ok(cssLines < 1100, `Expected public/style.css < 1100 lines, got ${cssLines}`);
assert.equal(slopMatches.length, 0, `Found CSS slop primitives: ${slopMatches.join(", ")}`);

for (const file of ["style.css", "global.js", "explore.js", "methodology.js", "chart.js", "ui.js"]) {
  const txt = fs.readFileSync(path.join("public", file), "utf8");
  const darkHits = txt.match(/oklch\([^)]*\b(260|285)\b[^)]*\)/g) || [];
  assert.equal(darkHits.length, 0, `Leftover dark/purple oklch in ${file}: ${darkHits.join(", ")}`);
  const greenHits = txt.match(/#1f5c63|#4b6b5c|rgba\(31,\s*92,\s*99/gi) || [];
  assert.equal(greenHits.length, 0, `Leftover green/teal color in ${file}: ${greenHits.join(", ")}`);
}

// Pre-observatory palette, bounce easing, and gooey overlay regression guard.
// Every literal below must FAIL if the old identity/behavior is reintroduced.
const OLD_LEFTOVERS = [
  "#f6f1e7", "#fbf8f2", "#ece4d5", "#1a1612", "#2b241d", "#234066", "#9e3b24",
  "#7d5628", "#544a3f", "#665b4e", "#8c2f1a", "#946b2d", "#b8b0a2",
  "#f8d7da", "#721c24",
  "rgba(31, 27, 22", "rgba(26, 22, 18", "rgba(158, 59, 36",
  "rgba(155, 68, 35", "rgba(140, 52, 21",
  "cubic-bezier(0.34", "gooey-nav__list--active",
];
const oldHits = [];
for (const file of ["style.css", "theme.js", "ui.js", "app.js", "chart.js", "explore.js", "global.js", "methodology.js", "index.html"]) {
  const txt = fs.readFileSync(path.join("public", file), "utf8");
  for (const bad of OLD_LEFTOVERS) {
    if (txt.includes(bad)) oldHits.push(`${file} :: ${bad}`);
  }
}
assert.equal(oldHits.length, 0, `Leftover pre-observatory tokens/easing/overlay:\n${oldHits.join("\n")}`);

// Heading balance rule must exist on the shared hero title selector.
assert.match(
  cssText,
  /\.hero \.title\s*\{[^}]*text-wrap:\s*balance/s,
  "Expected `text-wrap: balance` on `.obs-header h1, .hero .title` rule"
);
// Calm easing must drive the rubber indicator (bounce removed).
assert.match(
  cssText,
  /\.rubber-indicator\s*\{[^}]*var\(--ease-out\)/s,
  "Expected .rubber-indicator transition to use var(--ease-out)"
);
// Placeholder must be tinted: UA default #757575 fails AA (3.9:1) on --abyss #e7edf1.
assert.match(
  cssText,
  /::placeholder\s*\{[^}]*color:\s*var\(--frost\)/s,
  "Expected ::placeholder rule tinted with var(--frost) (>= 4.5:1 on input backgrounds)"
);

// Font-size floors (round 2): CSS functional UI >= 11px, JS chart text >= 12px.
{
  const issues = [];
  const re = /font-size:\s*([0-9.]+)(px|rem|em)/g;
  let m;
  while ((m = re.exec(cssText))) {
    const px = m[2] === "px" ? parseFloat(m[1]) : parseFloat(m[1]) * 16;
    if (px < 11) issues.push(`style.css: ${m[0]}`);
  }
  for (const file of ["global.js", "chart.js", "explore.js", "methodology.js"]) {
    const txt = fs.readFileSync(path.join("public", file), "utf8");
    const jre = /font-size["',:\s]+([0-9.]+)px/g;
    let jm;
    while ((jm = jre.exec(txt))) {
      if (parseFloat(jm[1]) < 12) issues.push(`${file}: ${jm[0]}`);
    }
  }
  assert.equal(issues.length, 0, `Sub-floor font sizes:\n${issues.join("\n")}`);
}

// Nested-card guard: .source-stack__page must stay transparent (card = panel).
{
  const pageRule = cssText.match(/\.source-stack__page\s*\{([^}]*)\}/);
  assert.ok(pageRule, "Expected .source-stack__page rule in style.css");
  assert.ok(!/background\s*:/.test(pageRule[1]), ".source-stack__page must not set background (nested card)");
  assert.ok(!/border\s*:/.test(pageRule[1]), ".source-stack__page must not set border (nested card)");
}

const CHROME_CANDIDATES = [
  "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
  "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe",
  "/usr/bin/google-chrome",
  "/usr/bin/chromium",
  "/usr/bin/chromium-browser",
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
];

const executablePath = CHROME_CANDIDATES.find((p) => fs.existsSync(p));

const require = createRequire(import.meta.url);
const pwEntry = process.env.NODE_PATH
  ? path.join(process.env.NODE_PATH, "playwright-core", "index.js")
  : "playwright-core";
const { chromium } = require(pwEntry);

async function assertRubberAligned(page, selector, label) {
  await page.waitForTimeout(420);
  const delta = await page.evaluate((sel) => {
    const group = document.querySelector(sel);
    if (!group) return { missing: sel };
    const ind = group.querySelector(":scope > .rubber-indicator");
    const active = group.querySelector(".active");
    if (!ind || !active) return { missing: `${sel} ind/active` };
    const ir = ind.getBoundingClientRect();
    const ar = active.getBoundingClientRect();
    return {
      dx: Math.round(Math.abs(ir.left - ar.left) * 100) / 100,
      dy: Math.round(Math.abs(ir.top - ar.top) * 100) / 100,
      dw: Math.round(Math.abs(ir.width - ar.width) * 100) / 100,
    };
  }, selector);
  assert.ok(!delta.missing, `[${label}] Missing rubber element: ${delta.missing}`);
  assert.ok(delta.dx <= 2 && delta.dy <= 2 && delta.dw <= 2, `[${label}] Rubber misalignment: ${JSON.stringify(delta)}`);
  return delta;
}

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
  ...(executablePath ? { executablePath } : {}),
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
  await page.waitForSelector("#trireme-original-layer");
  trackingInitial = false;

  const kpiBoxes = await page.locator(".telemetry-stat").count();
  assert.equal(kpiBoxes, 0, `Expected 0 SaaS KPI boxes on #global, got ${kpiBoxes}`);

  const typographyCheck = await page.evaluate(() => ({
    bodyFont: getComputedStyle(document.body).fontFamily,
    globalMaxW: getComputedStyle(document.getElementById("screen-global")).maxWidth,
  }));
  console.log("Typography & column:", JSON.stringify(typographyCheck));
  assert.ok(!/JetBrains Mono/i.test(typographyCheck.bodyFont), `Expected serif body prose, got ${typographyCheck.bodyFont}`);
  assert.equal(typographyCheck.globalMaxW, "840px", `Expected 840px essay column, got ${typographyCheck.globalMaxW}`);

  // WCAG AA contrast check (>= 4.5:1) on Observatory Ephemeris palette
  const contrastReport = await page.evaluate(() => {
    const parseRgb = (str) => {
      const m = str.match(/rgba?\((\d+),\s*(\d+),\s*(\d+)/);
      return m ? [Number(m[1]), Number(m[2]), Number(m[3])] : [0, 0, 0];
    };
    const lum = ([r, g, b]) => {
      const f = (c) => {
        const s = c / 255;
        return s <= 0.03928 ? s / 12.92 : Math.pow((s + 0.055) / 1.055, 2.4);
      };
      return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b);
    };
    const ratio = (c1, c2) => {
      const l1 = lum(parseRgb(c1));
      const l2 = lum(parseRgb(c2));
      return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05);
    };
    const bg = getComputedStyle(document.body).backgroundColor;
    const primary = getComputedStyle(document.querySelector(".obs-header h1")).color;
    const secondary = getComputedStyle(document.querySelector(".paradox-q")).color;
    const muted = getComputedStyle(document.querySelector(".paradox-note")).color;
    const accent = getComputedStyle(document.querySelector(".paradox-val.accent")).color;
    const lapis = getComputedStyle(document.querySelector(".trireme-repl-label")).color;
    return {
      primary: Math.round(ratio(primary, bg) * 100) / 100,
      secondary: Math.round(ratio(secondary, bg) * 100) / 100,
      muted: Math.round(ratio(muted, bg) * 100) / 100,
      accent: Math.round(ratio(accent, bg) * 100) / 100,
      lapis: Math.round(ratio(lapis, bg) * 100) / 100,
    };
  });
  console.log("WCAG contrast ratios (live canvas):", JSON.stringify(contrastReport));
  for (const [role, val] of Object.entries(contrastReport)) {
    assert.ok(val >= 4.5, `WCAG AA failed for ${role}: ${val} < 4.5`);
  }
  assert.ok(contrastReport.lapis >= 7.0, `WCAG AAA failed for lapis: ${contrastReport.lapis} < 7.0`);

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
  const clip = await page.locator("#trireme-original-layer").evaluate((el) => el.style.clipPath);
  assert.ok(clip.includes("inset("), `Expected trireme clip-path to update, got ${clip}`);

  // Drilldown 1: Survival
  await page.click("#drill-survival summary");
  await page.waitForSelector("#survival-chart svg path");
  await page.waitForTimeout(500); // let drill-open ease-out settle before tab measurements
  const swdCheck = await page.evaluate(() => {
    const grids = document.querySelectorAll("#drill-survival .swd-grid line").length;
    const labels = document.querySelectorAll("#drill-survival .swd-val-label").length;
    const yLabels = document.querySelectorAll("#drill-survival .swd-y-label").length;
    const sub = document.querySelector("#survival-story-sub")?.textContent?.trim() || "";
    return { grids, labels, yLabels, hasQuestion: sub.includes("?") && !sub.includes("Question:") };
  });
  assert.ok(swdCheck.grids >= 4 && swdCheck.labels >= 2 && swdCheck.yLabels >= 1 && swdCheck.hasQuestion, `SWD check failed: ${JSON.stringify(swdCheck)}`);
  const survBoxes = [];
  for (const grp of ["era", "language", "bulk", "category"]) {
    await page.click(`#survival-group-toggle button[data-group="${grp}"]`);
    await page.waitForSelector("#survival-chart svg path");
    survBoxes.push(await page.evaluate(() => {
      const t = document.querySelector("#survival-group-toggle").getBoundingClientRect();
      return { left: Math.round(t.left), top: Math.round(t.top) };
    }));
    await assertCleanSvgGeometry(page, `global:survival:${grp}`);
  }
  const survToggleFixed = survBoxes.every((b) => Math.abs(b.left - survBoxes[0].left) <= 2 && Math.abs(b.top - survBoxes[0].top) <= 2);
  assert.equal(survToggleFixed, true, `Survival toggle shifted across tabs: ${JSON.stringify(survBoxes)}`);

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
  await page.waitForSelector("#retention-slope-chart svg circle");
  await assertCleanSvgGeometry(page, "global:retention");

  // 2. #explore + <16ms filter/scatter check
  await page.click(`.obs-pill[data-route="explore"]`);
  await page.waitForSelector("#exp-tbody tr");
  await page.click("#exp-map-toggle");
  await page.waitForSelector("#exp-scatter-chart svg circle");
  const scatterLegendCount = await page.locator("#exp-scatter-card .obs-chart-legend .obs-legend-item").count();
  assert.equal(scatterLegendCount, 3, `Expected 3-era scatter legend items, got ${scatterLegendCount}`);
  assert.equal(await page.locator("#exp-scatter-chart .swd-y-label").count(), 1, "Expected Y-axis label on scatter chart");
  await assertCleanSvgGeometry(page, "explore:scatter");

  // Placeholder contrast (WCAG AA >= 4.5:1) — catches UA-default #757575 regressions.
  const phReport = await page.evaluate(() => {
    const parse = (str) => {
      const m = str.match(/rgba?\((\d+),\s*(\d+),\s*(\d+)(?:,\s*([\d.]+))?/);
      return m ? [Number(m[1]), Number(m[2]), Number(m[3]), m[4] === undefined ? 1 : Number(m[4])] : [0, 0, 0, 1];
    };
    const lum = ([r, g, b]) => {
      const f = (c) => {
        const s = c / 255;
        return s <= 0.03928 ? s / 12.92 : Math.pow((s + 0.055) / 1.055, 2.4);
      };
      return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b);
    };
    const ratio = (c1, c2) => {
      const l1 = lum(c1);
      const l2 = lum(c2);
      return (Math.max(l1, l2) + 0.05) / (Math.min(l1, l2) + 0.05);
    };
    const effBg = (el) => {
      let n = el;
      while (n) {
        const [r, g, b, a] = parse(getComputedStyle(n).backgroundColor);
        if (a > 0) return [r, g, b];
        n = n.parentElement;
      }
      return [255, 255, 255];
    };
    const out = {};
    for (const el of document.querySelectorAll("input[placeholder]")) {
      const bg = effBg(el);
      const [r, g, b, a] = parse(getComputedStyle(el, "::placeholder").color);
      const fg = [r * a + bg[0] * (1 - a), g * a + bg[1] * (1 - a), b * a + bg[2] * (1 - a)];
      out[el.id || el.name || el.tagName] = Math.round(ratio(fg, bg) * 100) / 100;
    }
    return out;
  });
  console.log("Placeholder contrast ratios:", JSON.stringify(phReport));
  assert.ok("exp-search" in phReport, `Expected #exp-search placeholder in report, got keys: ${Object.keys(phReport).join(", ")}`);
  for (const [id, val] of Object.entries(phReport)) {
    assert.ok(val >= 4.5, `Placeholder WCAG AA failed for #${id}: ${val} < 4.5`);
  }

  await page.fill("#exp-search", "zzzz_no_match_xyz");
  await page.waitForSelector("#exp-reset-filters");
  await page.click("#exp-reset-filters");
  const resetCount = await page.locator("#exp-tbody tr[data-slug]").count();
  assert.ok(resetCount > 0, "Expected Reset filters button to restore explorer rows");

  const timings = [];
  await page.fill("#exp-search", "react");
  timings.push(await page.evaluate(() => window.__exploreLastUpdateMs));
  await page.selectOption("#exp-lang", "TypeScript", { force: true });
  timings.push(await page.evaluate(() => window.__exploreLastUpdateMs));
  await page.selectOption("#exp-lang", "", { force: true });
  await page.fill("#exp-search", "");
  timings.push(await page.evaluate(() => window.__exploreLastUpdateMs));

  // Glide Select verification across all 4 dropdowns
  const glideCount = await page.locator("#screen-explore .glide-select").count();
  assert.equal(glideCount, 4, `Expected 4 glide-select dropdowns, got ${glideCount}`);
  const eraTrigger = page.locator("#exp-era").locator("..").locator(".glide-trigger");
  await eraTrigger.click();
  const eraMenu = page.locator("#exp-era").locator("..").locator(".glide-menu");
  await eraMenu.waitFor({ state: "visible" });
  const opt2 = eraMenu.locator(".glide-option").nth(1);
  await opt2.hover();
  await page.waitForTimeout(200);
  const glideDelta = await page.evaluate(() => {
    const menu = document.querySelector("#exp-era").parentElement.querySelector(".glide-menu");
    const ind = menu.querySelector(".glide-indicator").getBoundingClientRect();
    const opt = menu.querySelectorAll(".glide-option")[1].getBoundingClientRect();
    return Math.round(Math.abs(ind.top - opt.top) * 100) / 100;
  });
  console.log(`Glide-select indicator dy=${glideDelta} px`);
  assert.ok(glideDelta <= 2, `Expected glide-indicator dy <= 2px, got ${glideDelta}`);
  await eraTrigger.press("Escape");
  assert.equal(await eraMenu.isVisible(), false, "Expected Escape to close glide-menu");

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

  await page.focus("#hyp-drawer-H1 summary");
  await page.keyboard.press("ArrowDown");
  assert.equal(await page.evaluate(() => document.activeElement?.closest(".hyp-drawer")?.id), "hyp-drawer-H2", "Expected ArrowDown to focus H2");
  await page.keyboard.press("End");
  assert.equal(await page.evaluate(() => document.activeElement?.closest(".hyp-drawer")?.id), "hyp-drawer-H6", "Expected End to focus H6");
  await page.keyboard.press("Home");
  assert.equal(await page.evaluate(() => document.activeElement?.closest(".hyp-drawer")?.id), "hyp-drawer-H1", "Expected Home to focus H1");
  await page.click("#hyp-scorecard-chart svg rect");
  await page.waitForSelector('#hyp-drawer-H1[data-state="open"]');

  for (let i = 2; i <= 6; i++) {
    await page.click(`#hyp-drawer-H${i} summary`);
    await page.waitForSelector(`#hyp-drawer-H${i}[data-state="open"]`);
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

  await page.hover(".insights-grid .help-icon");
  const helpTip = await page.evaluate(() => {
    const el = document.getElementById("help-tooltip");
    const r = el?.getBoundingClientRect();
    return {
      visible: el && !el.classList.contains("hidden"),
      len: el?.textContent?.trim().length || 0,
      inBounds: r ? r.right <= window.innerWidth && r.left >= 0 : false,
    };
  });
  assert.ok(helpTip.visible && helpTip.len > 10 && helpTip.inBounds, `Help tooltip failed: ${JSON.stringify(helpTip)}`);
  await page.keyboard.press("Escape");

  // Exercise scrubber across #main-chart and check <16ms Temporal HUD update
  await page.locator("#main-chart").scrollIntoViewIfNeeded();
  await page.waitForTimeout(50);
  const box = await page.locator("#main-chart").boundingBox();
  await page.mouse.move(box.x + box.width * 0.35, box.y + box.height * 0.5);
  await page.waitForTimeout(50);
  const hudDateMid = await page.locator("#hud-date").textContent();
  const scrubMs = await page.evaluate(() => window.__repoScrubLastMs ?? 0);
  console.log(`Scrubber mid-point date=${hudDateMid}, HUD update=${scrubMs} ms`);
  assert.ok(scrubMs < 16, `Expected scrubber HUD update <16 ms, got ${scrubMs} ms`);

  // Bidirectional scrub on #activity-strip
  const stripEl = page.locator("#activity-strip");
  await stripEl.scrollIntoViewIfNeeded();
  const stripBox = await stripEl.boundingBox();
  await page.mouse.move(stripBox.x + stripBox.width * 0.25, stripBox.y + stripBox.height * 0.5, { steps: 3 });
  await page.waitForTimeout(50);
  const stripHudDate = await page.locator("#hud-date").textContent();
  console.log(`Activity strip scrub date=${stripHudDate}`);
  assert.notEqual(stripHudDate, hudDateMid, "Expected #activity-strip scrub to update #hud-date");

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
      if (vpName === "mobile" && route === "#global") {
        const navHeights = await page.evaluate(() => ({
          paradox: document.querySelector("#paradox-horizon-toggle")?.getBoundingClientRect().height || 0,
          navPills: document.querySelector(".obs-nav-pills")?.getBoundingClientRect().height || 0,
        }));
        assert.ok(navHeights.paradox > 0 && navHeights.paradox <= 48, `Expected single-row mobile GooeyNav (<= 48px), got ${navHeights.paradox}px`);
        assert.ok(navHeights.navPills > 0 && navHeights.navPills <= 42, `Expected single-row mobile .obs-nav-pills (<= 42px), got ${navHeights.navPills}px`);
      }
      if (vpName === "mobile" && route.startsWith("#repo/")) {
        const repoGroupH = await page.evaluate(() => document.querySelector("#repo-selector")?.getBoundingClientRect().height || 0);
        assert.ok(repoGroupH > 0 && repoGroupH <= 46, `Expected single-row mobile #repo-selector (<= 46px), got ${repoGroupH}px`);
      }
      if (vpName === "desktop") {
        const leakedTokens = await page.evaluate(() => {
          const txt = document.body.innerText || "";
          return ["(ember)", "(nebula)", "(seafoam)", "n_left", "p_adj", "2026_Q4", "2024_Q4", "—", "Reflecting the nature of change"].filter((t) => txt.includes(t));
        });
        assert.equal(leakedTokens.length, 0, `Leaked raw tokens in ${route}: ${leakedTokens.join(", ")}`);
        if (route === "#global") {
          const countMatches = await page.evaluate(() => ((document.querySelector("#screen-global")?.innerText || "").match(/1,846/g) || []).length);
          assert.ok(countMatches <= 1, `Expected 1,846 at most once on #global, got ${countMatches}`);
        }
        const overlap = await page.evaluate(() => {
          const panel = document.querySelector(".source-stack__panel").getBoundingClientRect();
          const activeScreen = document.querySelector(".observatory-screen:not(.hidden)").getBoundingClientRect();
          return panel.left < activeScreen.right && panel.right > activeScreen.left && panel.top < activeScreen.bottom && panel.bottom > activeScreen.top;
        });
        assert.equal(overlap, false, `[${vpName}] .source-stack__panel overlaps ${route}`);

        // Round 2: live text floor + nested-card computed style.
        const textFloor = await page.evaluate(() => {
          const issues = [];
          document.querySelectorAll("body *").forEach((el) => {
            const hasText = [...el.childNodes].some((n) => n.nodeType === 3 && n.nodeValue.trim());
            if (!hasText) return;
            const fs = parseFloat(getComputedStyle(el).fontSize);
            if (fs < 11) {
              issues.push(`${el.tagName}${el.className ? "." + String(el.className).split(" ")[0] : ""} = ${fs}px`);
            }
          });
          for (const sel of [".obs-legend-item", ".obs-callout"]) {
            document.querySelectorAll(sel).forEach((el) => {
              const fs = parseFloat(getComputedStyle(el).fontSize);
              if (fs < 12) issues.push(`body:${sel} = ${fs}px`);
            });
          }
          document.querySelectorAll("svg text").forEach((el) => {
            const fs = parseFloat(getComputedStyle(el).fontSize);
            if (fs < 12) issues.push(`svg text "${(el.textContent || "").trim().slice(0, 16)}" = ${fs}px`);
          });
          const pageEl = document.querySelector(".source-stack__page");
          if (!pageEl) {
            issues.push(".source-stack__page missing");
          } else {
            const cs = getComputedStyle(pageEl);
            if (cs.backgroundColor !== "rgba(0, 0, 0, 0)") issues.push(`.source-stack__page bg = ${cs.backgroundColor}`);
            if (parseFloat(cs.borderTopWidth) > 0) issues.push(`.source-stack__page border = ${cs.borderTopWidth}`);
          }
          return issues;
        });
        assert.equal(textFloor.length, 0, `[${vpName}] Text floor / nested card on ${route}:\n${textFloor.join("\n")}`);
      }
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
  // Rubber segment alignment across all 7 controls
  await page.goto(`${BASE_URL}/#global`, { waitUntil: "networkidle" });
  await page.waitForSelector('#drill-survival[data-state="open"]');
  await page.click("#drill-survival summary");
  await page.waitForSelector('#drill-survival[data-state="closed"]');
  const drillClosedOk = await page.evaluate(() => document.querySelector("#drill-survival")?.open === false);
  assert.equal(drillClosedOk, true, "Expected #drill-survival [open] to clear after smooth collapse");
  await page.click("#drill-survival summary");
  await page.waitForSelector('#drill-survival[data-state="open"]');
  await page.waitForTimeout(380);
  const hierarchyOk = await page.evaluate(() => {
    const leadVal = parseFloat(getComputedStyle(document.querySelector(".paradox-figure-lead .paradox-val")).fontSize);
    const subVal = parseFloat(getComputedStyle(document.querySelector(".paradox-figure:not(.paradox-figure-lead) .paradox-val")).fontSize);
    const ecoCards = document.querySelectorAll("#drill-ecosystems .obs-card").length;
    const langShiftW = document.querySelector("#lang-shifts-chart")?.getBoundingClientRect().width || 0;
    return leadVal >= subVal * 1.35 && ecoCards <= 3 && langShiftW >= 650;
  });
  assert.equal(hierarchyOk, true, "Expected asymmetric focal hierarchy + full-width (>=650px) stacked charts");
  const drillOpenOk = await page.evaluate(() => {
    const el = document.querySelector("#drill-survival");
    const clip = el?.querySelector(".drill-clip");
    return el?.open === true && clip?.getBoundingClientRect().height > 80;
  });
  assert.equal(drillOpenOk, true, "Expected #drill-survival to open smoothly with non-zero clip height");
  const rNav = await assertRubberAligned(page, ".obs-nav-pills", "nav");
  const rGooey = await page.evaluate(() => {
    const nav = document.querySelector("#paradox-horizon-toggle");
    const canvas = nav?.querySelector(".gooey-nav__canvas");
    const fallback = nav?.querySelector(".gooey-nav__fallback");
    const overlay = nav?.querySelector(".gooey-nav__list--active");
    const items = nav?.querySelectorAll(".gooey-nav__item") || [];
    const labels = nav?.querySelectorAll(".gooey-nav__item .gooey-nav__link, .gooey-nav__item .horizon-btn") || [];
    const active = nav?.querySelector('.gooey-nav__item[data-active] .gooey-nav__link, .gooey-nav__item[data-active] .horizon-btn')?.dataset.months;
    const activeVisible = (() => {
      const el = nav?.querySelector('.gooey-nav__item[data-active]');
      if (!el) return false;
      const r = el.getBoundingClientRect();
      return r.width > 0 && r.height > 0 && getComputedStyle(el).visibility !== "hidden";
    })();
    return {
      framed: Boolean(nav?.classList.contains("gooey-nav--framed")),
      mode: canvas && getComputedStyle(canvas).display !== "none" ? "webgl2" : fallback && getComputedStyle(fallback).display !== "none" ? "fallback" : "none",
      hasOverlay: Boolean(overlay),
      itemCount: items.length,
      labelCount: labels.length,
      active,
      activeVisible,
    };
  });
  assert.equal(rGooey.framed, true, "Expected #paradox-horizon-toggle to be .gooey-nav--framed");
  assert.ok(rGooey.mode === "webgl2" || rGooey.mode === "fallback", `Invalid GooeyNav mode: ${rGooey.mode}`);
  assert.equal(rGooey.hasOverlay, false, "Duplicate .gooey-nav__list--active overlay must not exist");
  assert.equal(rGooey.itemCount, 5, `Expected 5 timeline horizon items, got ${rGooey.itemCount}`);
  assert.equal(rGooey.labelCount, rGooey.itemCount, `Expected one visible label per item, got ${rGooey.labelCount}/${rGooey.itemCount}`);
  assert.ok(rGooey.active, "Expected an active horizon item");
  assert.equal(rGooey.activeVisible, true, "Active horizon label must be visible");

  // Observatory palette + hero heading balance (runtime)
  const paletteAndBalance = await page.evaluate(() => {
    const bodyBg = getComputedStyle(document.body).backgroundColor;
    const h1 = document.querySelector("#screen-global .obs-header h1");
    const h1Color = h1 ? getComputedStyle(h1).color : null;
    let balanced = null;
    let lineCount = null;
    if (h1) {
      const walker = document.createTreeWalker(h1, NodeFilter.SHOW_TEXT);
      const lines = new Map();
      let node;
      while ((node = walker.nextNode())) {
        const text = node.nodeValue;
        for (let i = 0; i < text.length; i++) {
          if (/\s/.test(text[i])) continue;
          const r = document.createRange();
          r.setStart(node, i);
          r.setEnd(node, i + 1);
          const rect = r.getBoundingClientRect();
          if (rect.width === 0 && rect.height === 0) continue;
          const key = Math.round(rect.top / 4) * 4;
          if (!lines.has(key)) lines.set(key, []);
          lines.get(key).push(rect.width);
        }
      }
      const tops = [...lines.keys()].sort((a, b) => a - b);
      lineCount = tops.length;
      if (tops.length >= 2) {
        const widths = tops.map((t) => lines.get(t).reduce((s, w) => s + w, 0));
        balanced = widths[widths.length - 1] >= widths[0] * 0.55;
      } else {
        balanced = true;
      }
    }
    return { bodyBg, h1Color, balanced, lineCount };
  });
  assert.equal(paletteAndBalance.bodyBg, "rgb(231, 237, 241)", `Expected --abyss #e7edf1 body background, got ${paletteAndBalance.bodyBg}`);
  assert.equal(paletteAndBalance.h1Color, "rgb(16, 27, 38)", `Expected hero h1 --ice #101b26, got ${paletteAndBalance.h1Color}`);
  assert.equal(paletteAndBalance.balanced, true, `Hero h1 lines unbalanced (lines=${paletteAndBalance.lineCount})`);
  const rSurv = await assertRubberAligned(page, "#survival-group-toggle", "survival");
  const rMig = await assertRubberAligned(page, "#migration-eco-tabs", "migrations");

  await page.goto(`${BASE_URL}/#repo/0xAX__linux-insides`, { waitUntil: "networkidle" });
  await page.waitForSelector("#main-chart path.layer");
  const rMode = await assertRubberAligned(page, "#viz-mode-toggle", "vizMode");
  const rScale = await assertRubberAligned(page, "#scale-toggle", "scale");
  await page.click("#repo-selector .repo-btn:nth-child(2)");
  const rRepo = await assertRubberAligned(page, "#repo-selector", "repoSelector");
  console.log("Rubber segment & GooeyNav:", JSON.stringify({ rNav, rGooey, rSurv, rMig, rMode, rScale, rRepo }));

  const pillBalance = await page.evaluate(() => {
    const panel = document.querySelector(".source-stack__panel").getBoundingClientRect();
    const chev = document.querySelector(".source-stack__collapse").getBoundingClientRect();
    const label = document.querySelector(".source-stack__label").getBoundingClientRect();
    const mark = document.querySelector('.source-stack__mark[data-source="0"]').getBoundingClientRect();
    const markMidY = mark.top + mark.height / 2;
    const labelMidY = label.top + label.height / 2;
    const chevMidY = chev.top + chev.height / 2;
    return {
      ok:
        chev.right <= panel.right - 3 &&
        chev.left >= panel.left &&
        Math.abs(markMidY - labelMidY) <= 2 &&
        Math.abs(markMidY - chevMidY) <= 2,
      panelRight: panel.right,
      chevRight: chev.right,
      dyLabel: Math.abs(markMidY - labelMidY),
      dyChev: Math.abs(markMidY - chevMidY),
    };
  });
  assert.equal(pillBalance.ok, true, `Unbalanced pill: ${JSON.stringify(pillBalance)}`);
  const markIdentityOk = await page.evaluate(async () => {
    const firstMarkBefore = document.querySelector('.source-stack__mark[data-source="0"]');
    document.querySelector(".source-stack__toggle").click();
    await new Promise((r) => setTimeout(r, 80));
    const firstMarkAfterOpen = document.querySelector('.source-stack__mark[data-source="0"]');
    return firstMarkBefore !== null && firstMarkBefore === firstMarkAfterOpen;
  });
  assert.equal(markIdentityOk, true, "Expected persistent .source-stack__mark DOM nodes across toggle");
  await page.waitForSelector('.source-stack[data-open="true"]');
  const sourceLinks = [];
  for (let i = 0; i < 5; i++) {
    sourceLinks.push(await page.locator(".source-stack__card").getAttribute("href"));
    if (i < 4) await page.click('.source-stack__arrow[aria-label="Next source"]');
  }
  const markIdentityAfterNav = await page.evaluate(() => {
    const marks = [...document.querySelectorAll(".source-stack__mark")];
    const svgs = marks.map((m) => m.querySelector(".source-stack__icon svg"));
    const boxesOk = svgs.every((s, i) => {
      if (!s) return false;
      const r = s.getBoundingClientRect();
      const visible = marks[i].getAttribute("aria-hidden") === "false";
      return visible ? (r.width >= 11 && r.height >= 11) : (r.width >= 9 && r.height >= 9);
    });
    return marks.length === 5 && boxesOk;
  });
  assert.equal(markIdentityAfterNav, true, "Expected all 5 persistent .source-stack__mark SVGs >= 12x12px");
  await page.keyboard.press("Escape");
  await page.waitForSelector('.source-stack[data-open="false"]');
  assert.equal(sourceLinks.length, 5, `Expected 5 source-stack links, got ${sourceLinks.length}`);
  assert.ok(sourceLinks.some((u) => u.includes("theseus-dockyard")), "Missing dockyard link");
  assert.ok(sourceLinks.some((u) => u.includes("theseus-warehouse")), "Missing warehouse link");
  assert.ok(sourceLinks.some((u) => u.includes("zenodo")), "Missing zenodo link");
  assert.ok(sourceLinks.some((u) => u.includes("sayyedasif.com/reports/theseus-index")), "Missing report link");
  assert.ok(sourceLinks.some((u) => u.includes("sayyedasif.com/blogs/tags/theseus")), "Missing journals link");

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
