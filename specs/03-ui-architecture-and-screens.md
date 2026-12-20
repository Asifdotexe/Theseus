# 03 — UI Architecture, Screens & Navigation

## Objective
Evolve `Asifdotexe/Theseus` from a single-page 6-repo prototype into a **multi-screen Observatory** supporting both **Global (Corpus-Wide)** and **Per-Repository** exploration, while preserving the dark astronomical aesthetic (`DESIGN.md`) and fixing the 5 UX issues identified in `UI_UX_AUDIT_AND_VISION.md`.

---

## 1. Visual Identity & Design Tokens (From `DESIGN.md`)
- **Surface Hierarchy:** `abyss` (`oklch(2.5% 0.005 260)`) canvas, `surface` (`oklch(7% 0.008 260)`) cards, `surface-raised` (`oklch(10% 0.01 260)`) interactive panels.
- **Accents:** `seafoam` (`oklch(68% 0.14 195)`) for primary active states & modern code; `ember` (`oklch(72% 0.16 65)`) for ancient strata & AI/alert highlights; `nebula` (`oklch(52% 0.22 285)`) for secondary series.
- **Typography:** `Playfair Display` for editorial titles/section headers; `JetBrains Mono` for data, metrics, axes, and fossil coordinates.
- **Geological Aging Ramp (Replaces Rainbow Modulo Palette):**
  - Instead of `(195 + yearIdx * 36) % 360`, map each `author_year` relative to the repo's oldest year on a continuous perceptual ramp:
    - **Ancient strata (oldest):** deep bronze / pyrite (`oklch(58% 0.12 65)`)
    - **Mid-era strata:** muted slate / teal (`oklch(62% 0.09 165)`)
    - **Recent strata (newest):** crisp glacial seafoam (`oklch(76% 0.12 195)`)

---

## 2. Navigation & Four-Screen Information Architecture

Use clean hash/query routing (`#global`, `#explore`, `#repo/facebook__react`, `#methodology`) so every view and repository is deep-linkable and works with static Cloudflare Workers Assets.

### Top Observatory Bar (Persistent)
- **Left:** Ship of Theseus emblem + title + active dataset badge (`v2026.Q4 · 1,858 Repos · Zenodo DOI`).
- **Center Navigation Pills:**
  1. **Global Index** (`#global`) — Macro corpus trends & 2026 Wrapped telemetry
  2. **Corpus Explorer** (`#explore`) — Searchable/filterable directory of all 1,858 repositories
  3. **Repo Observatory** (`#repo/<slug>`) — Deep-dive geological strata & telemetry for one repository
  4. **Hypotheses & Method** (`#methodology`) — H1–H6 statistical scorecard, definitions, and open-data links
- **Right:** Quick Repo Jump (`Cmd/Ctrl + K` command palette / search input) to jump straight to any repo from anywhere.

---

## 3. Screen Breakdown

### Screen 1: Global Index (`#global`)
Answers *"How does open-source code age and evolve across 1,858 repositories?"*
- **Hero Telemetry Strip (Asymmetric, Not Identical Boxes):**
  - 12-Month Source Retention / Half-Life headline + QoQ delta.
  - Matched YoY Bot Commit Share (`5.53% -> 6.12%`).
  - Observable AI-Attributed Commit Peak (`16.8%` Oct 2026).
  - Median Direct Dependencies (`60.5` pkgs/repo).
- **Tab / Section Switcher within Global Index:**
  - **Survival Curves:** Interactive Kaplan-Meier survival curves comparing `source` vs. `test` vs. `config_ci` vs. `docs`, `Pre-LLM (2019-2022)` vs. `AI-Era (2023-2026)`, and by primary language.
  - **Ecosystems & Migrations:** Language share shifts (`2025 vs 2026`), Top Packages, and interactive small-multiples for **Python, JS/TS, Rust, Go** incumbent-vs-challenger migrations + Dependency Bloat curve.
  - **AI & Bot Telemetry:** Monthly AI co-author vs. autonomous bot surge, Agent Share (`Claude`, `Copilot`, `Cursor`), Commit Hygiene by AI tier (`Zero` / `Low` / `High`), and Language × Era AI adoption dumbbell chart.
  - **Retention by Size:** Slopegraph comparing `Small`, `Medium`, `Large`, and `Monorepo` 12-month retention.

### Screen 2: Corpus Explorer (`#explore`)
Answers *"Which repositories are in the index, and how do they compare?"*
- **Filter Bar:**
  - Search by `owner/repo`
  - Filter by `primary_language` (`Python`, `Rust`, `TypeScript`, `Go`, `C`, `C++`, `Java`, etc.)
  - Filter by `era_cohort` (`pre_2018`, `2018_2022`, `2023_2026`)
  - Filter by `size_tier` (`Small`, `Medium`, `Large`, `Monorepo`)
  - Filter by `scrape_status` (`completed`, `partial`)
- **Interactive Scatter / Bubble Overview (Optional Toggle):**
  - Plot `latest_source_lines` (log X) vs. `latest_mean_age_years` (Y), colored by `primary_language` or `era_cohort`, clickable to open that repo.
- **Sortable Data Table:**
  - Columns: Repository, Language, Era, Stars, Source Lines, Mean Age (yrs), Months Tracked, (AI Share %, Bot Share % once exported).
  - Clicking any row navigates to `#repo/<slug>`.

### Screen 3: Repo Observatory (`#repo/<slug>`)
Answers *"How much of THIS repository's original code survives, and what changed it?"*
- **Repo Header:** `owner/repo`, GitHub link, `primary_language`, `era_cohort`, `spdx_id`, `stargazer_count`, `scrape_status` badge.
- **Primary Canvas — The Living Strata (D3 Stacked Area):**
  - **Modes:** `Chronological` (absolute lines) | `Identity %` (100% normalized share) | `Log Scale`.
  - **Geological Palette:** Color-ramped by `author_year` from ancient bronze to glacial seafoam.
  - **Core Sample Interaction:** Hover or click any year layer to isolate that cohort's survival curve from birth to HEAD.
  - **Synchronized Temporal Scrubber:** Dragging across any month dynamically updates the **Temporal HUD** (foundation %, mean age at that month, total lines, active contributors, commits in that month, and bulk-event flag) so the HUD never stays frozen at HEAD.
- **Secondary Synchronized Strip — Monthly Activity & Automation:**
  - Aligned on the exact same X-axis (`snapshot_date`): commits/month, unique authors/month, AI commits vs. bot commits, and `is_bulk_event_suspected` markers.
- **The Relic Chamber (Fossils):**
  - Elevated museum-pedestal cards for `genesis` (oldest surviving line) and `survivor` (oldest non-genesis relic) showing `file_path`, `file_category`, `year`, `commit_sha` (linked to GitHub commit), and `line_number`.
- **Declared Dependencies Panel:**
  - Top declared packages from `top_dependencies[]` grouped by `ecosystem` and `dep_kind` (`runtime` vs. `dev`), with a direct link to the ecosystem's migration chart in `#global`.

### Screen 4: Hypotheses & Methodology (`#methodology`)
Answers *"What did Project Theseus prove statistically, and how is it measured?"*
- **H1–H6 Interactive Diverging Scorecard:** D3 horizontal diverging bar chart on bounded `[-1, +1]` scale (`[δ]`, `[r]`, `[ρ]`), showing `Supported` (with practical magnitude badge: `negligible` vs. `small`) vs. `Null Retained`, and expandable method drawers (`H0`, `H1`, `p_adj`, `n`).
- **Metric & Tier Definitions Table:** Clean reference for `Matched Repositories`, `12-Month Retention`, `Bot Commits`, `AI-Attributed Commits`, and size tiers.
- **Open Data & Citation:** Links to Zenodo DOI (`10.5281/zenodo.25393776`), Hugging Face (`AsifSayyed/theseus-warehouse`), and `Asifdotexe/theseus-dockyard`.
- *(Remove the legacy "Request a repository" form and bloated SEO FAQ accordion from the main reading flow.)*
