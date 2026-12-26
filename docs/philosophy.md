# Philosophy

Plutarch's Ship of Theseus asks a simple question: if every wooden plank on a ship is replaced one by one over time, is it still the same ship?

Software repositories live through that paradox continuously. Maintainers leave, frameworks are rewritten, lockfiles churn, and eventually the last line from the initial commit is deleted, yet the repository keeps its name, URL, and star count.

---

## Core principles

### 1. Story first, telemetry on demand

Every view in the Observatory opens with one plain-language human question and a focal visual, tucking deep breakdowns inside progressive `<details>` disclosures:

- *How long does one line live on average?* (Mean Code Age)
- *How much code is still here after 1 year?* (12-Month Source Survival)
- *When is half the ship replaced?* (Median Cohort Half-Life)
- *Which planks were replaced by bots & AI?* (Matched Bot & AI Commit Share)

### 2. Capture everything useful in one pass

Running `git blame` across 1,846 repositories and decades of monthly snapshots is the single most expensive operation in the system. The Rust engine (`theseus-engine`) captures file taxonomy, line-age cohorts, zero-blame commit activity, manifest dependencies, and license-safe fossils in a single commit walk so the corpus never has to be re-scraped just because a downstream column was forgotten.

### 3. Stratification over popularity bias

Scraping only top-starred GitHub repositories over-represents recent web frameworks. `theseus-dockyard` uses a **15-bucket stratified corpus** (`5 language groups × 3 creation eras`) with largest-remainder rounding, plus a Git-tracked **frozen longitudinal cohort** (`samples/base_sample.json`), so edition-to-edition comparisons measure real code turnover rather than panel composition drift.

### 4. Zero-build, zero-slop frontend

`Theseus` (`public/`) intentionally has no bundler, no React runtime, and no server-side API. Pre-sliced static JSON payloads (`<120 KB` upfront) and vanilla ES6 + D3.js render on Cloudflare Workers with dual-theme parity (light & dark) and WCAG 2.2 AA contrast.
