# 04 — Visualizations & Metrics Specification

## Objective
Map every dataset dimension to its ideal D3 v7 visualization type, interactive controls, and exact metric definitions for both **Global** and **Per-Repo** views.

---

## 1. Global View Visualizations

| Module | Visualization Type | X-Axis / Encoding | Y-Axis / Encoding | Key Interactions |
| :--- | :--- | :--- | :--- | :--- |
| **Corpus Survival Curves** | Multi-series Line Chart (with confidence/cohort count tooltip) | Cohort Age (`age_months`, 0–240+) | Surviving Share (`survival`, 0%–100%) | Toggle grouping: `Category` (`source`, `test`, `config_ci`, `docs`), `Era` (`Pre-LLM` vs `AI-Era`), `Language`, or `Bulk Sensitivity`. Hover shows `n_cohorts` and `median_survival`. |
| **Language Share Shifts** | Diverging Horizontal Bar Chart | Percentage-point shift (`delta_pp`, 2025 -> 2026) | Top gainers & decliners | Callout badge on `HTML` explaining the single-repo `halfrost/LeetCode-Go` outlier. |
| **Retention by Size Tier** | Slopegraph | `2025` vs. `2026` | 12-Month Retention (%) | Hover highlights tier (`Small`, `Medium`, `Large`, `Monorepo`) and shows repo count `n` for each year. |
| **Ecosystem Tooling Migrations** | Small-Multiples Line Grid (`Python`, `JS/TS`, `Rust`, `Go` tabs) | Snapshot Year (`2010–2026`) | Declared Repos Count | Ecosystem tabs; challenger lines in `ember`/`seafoam`, incumbents in muted `mist`/`frost`; direct endpoint labels. |
| **Dependency Bloat** | Dual Line Chart (Median vs. Mean) | Snapshot Year (`2010–2026`) | Unique Direct Packages / Repo | Hover shows Median vs. Mean gap (skew indicator). |
| **Bot Commit Share** | Dual-Year Monthly Line Chart | Month (`Dec–Nov`) | Bot Commit Share (%) | Compares 2025 (`5.53%` avg) vs. 2026 (`6.12%` avg). |
| **AI Adoption Surge** | Dual-Line / Stacked Area Chart | Month (`2024–2026`) | % of Commits | Separates `AI Co-authored` trailers from `Autonomous AI Bots`. |
| **AI Agent Share** | Ranked Horizontal Bar Chart | % of Observable AI Commits | Agent Family (`Claude`, `Copilot`, `Cursor`, etc.) | Hover shows raw commit count + caveat about silent IDE autocomplete. |
| **AI Commit Hygiene** | 4-Panel Grouped Bar Chart | AI Tier (`Zero-AI`, `Low-AI`, `High-AI`) | `<5m Burst %`, `Conventional %`, `Weekend %`, `Explicit Revert %` | Synchronized hover across all 4 panels. |
| **AI by Language × Era** | Dumbbell / Connected Dot Plot | AI Commit Share (%) | Programming Language | Connects `Pre-2018` dot to `2023–2026` dot per language. |
| **H1–H6 Scorecard** | Diverging Horizontal Bar Chart | Standardized Effect (`[-1, +1]`: `δ`, `r`, `ρ`) | Hypothesis (`H1`–`H6`) | Color-coded by verdict (`seafoam` = Supported, `frost` = Null Retained); click row to expand `H0`/`H1`/`p_adj` drawer. |

---

## 2. Per-Repo View Visualizations

| Module | Visualization Type | X-Axis / Encoding | Y-Axis / Encoding | Key Interactions |
| :--- | :--- | :--- | :--- | :--- |
| **The Living Strata** | D3 Stacked Area Chart (`Chronological` / `Identity %` / `Log`) | `snapshot_date` (monthly) | `source_lines` (or `%` share) stacked by `author_year` | **1. Temporal Scrubber:** Dragging updates the Temporal HUD to that exact month.<br>**2. Core Sample:** Clicking/hovering a year band isolates that year's survival trajectory.<br>**3. Geological Ramp:** Ancient bronze -> mid slate -> glacial seafoam. |
| **Commit & Automation Strip** | Synchronized Bar + Line Mini-Chart (locked X-axis with Strata) | `snapshot_date` (monthly) | `commits_in_month` (bars), `ai_commits` / `bot_commits` (stacked/overlay), `unique_authors_in_month` (line) | Vertical scrub line moves in lockstep with The Living Strata; highlights `is_bulk_event_suspected` months with an `ember` marker. |
| **Temporal HUD** | Live Synchronized Readout Bar | Bound to scrubbed `snapshot_date` (defaults to latest) | Foundation % remaining, Mean Code Age (yrs), Total Lines, Monthly Commits, Monthly Authors | Updates at 60fps during scrubber drag (`requestAnimationFrame` throttled). |
| **Relic Chamber** | Museum Pedestal Cards (metadata-only) | `genesis` & `survivor` fossils | `file_path`, `file_category`, `year`, `commit_sha`, `line_number` | External link to `https://github.com/<repo_id>/blob/<commit_sha>/<file_path>#L<line_number>`. |
| **Dependencies Matrix** | Grouped Pill / Filterable Mini-Table | `ecosystem` (`npm`, `pypi`, `cargo`, `go`) | `package`, `version_spec`, `dep_kind` (`runtime`/`dev`) | Clicking a package highlights whether it is an incumbent/challenger in Global Migrations. |

---

## 3. Corpus Explorer Visualizations (`#explore`)

- **Corpus Map (Optional Toggle):** Interactive D3 scatter plot of all 1,858 repositories:
  - X-axis: `latest_source_lines` (log scale)
  - Y-axis: `latest_mean_age_years`
  - Color: `primary_language` (or `era_cohort`)
  - Size: `sqrt(stargazer_count)`
  - Click any dot -> opens `#repo/<slug>`.
- **Searchable Corpus Table:** Virtualized or paginated (50 rows/page) client-side table over `index.json.repos[]` with instant search and multi-facet filters.
