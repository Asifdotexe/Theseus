# Observatory user guide

How to navigate the live Ship of Theseus Observatory at [theseus.asifdotexe.workers.dev](https://theseus.asifdotexe.workers.dev/).

---

## Navigation views

Use the bottom floating dock (`dock.js`) or `Cmd/Ctrl+K` to jump to any of the 1,846 repositories.

### 1. The Paradox (`#global`)

Implemented in `public/global.js`. It opens with Plutarch's Ship of Theseus paradox, a focal plank-replacement visual, and three unboxed typographic answers (mean code age, 12-month source survival, and median cohort half-life). Expandable `<details class="obs-drilldown">` disclosures reveal survival by file category, creation era (`pre_2018`, `2019_2022`, `2023_2026`), language group, and bulk-event sensitivity.

### 2. Browse 1,846 Ships (`#explore`)

Implemented in `public/explore.js`. Provides a filterable directory and scatter map across all 1,846 stratified repositories, with filters for language group, era cohort, and `owner/repo` search.

### 3. Living Strata (`#repo/<slug>`)

Implemented in `public/chart.js` and `public/ui.js`:

- Stacked area chart tracking line-age cohorts month by month using the Geological Aging Ramp (signal red `#a83224` for original timber through burnt umber to deep lapis `#1f4a78` for newly replaced planks).
- Temporal HUD and scrubber across any `YYYY-MM` snapshot at 60fps showing foundation percentage, mean age, and total lines.
- Core Sample isolation when clicking a cohort year in the legend to isolate that single vintage's decay curve.
- Commit and automation strip beneath the chart highlighting monthly commit velocity, bulk rewrites (`>30%` source files), and bot/AI commit activity.
- Relic Chamber and Declared Dependencies listing the oldest surviving "fossil" lines (for permissive-licensed repositories) and direct manifest dependencies (`pypi`, `npm`, `cargo`, `go`).

### 4. What We Proved (`#methodology`)

Implemented in `public/methodology.js`. Presents the six pre-specified confirmatory hypotheses (`H1-H6`), their statistical tests, Holm-Bonferroni adjusted `p`-values, effect sizes, and whether the data supports the hypothesis or retains the null.
