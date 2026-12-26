# System Architecture

This document traces the complete system from high-level (`L0`) stages down to every Rust module, Python script, frontend ES module, and CI/CD workflow across both `theseus-dockyard` and `Theseus`.

> Download or open [`theseus-architecture.drawio`](assets/diagrams/theseus-architecture.drawio) in [app.diagrams.net](https://app.diagrams.net/) to inspect Tab 1 (`L0 · System Overview`) and drill down into Tabs 2-6 (`L1`).

---

## L0 · End-to-End Stages

```mermaid
flowchart TD
    S1["Stage 1: Corpus & Stratification\n(build_corpus.py, ingest_repo_requests.py)"] --> S2["Stage 2: Scraping & Rust Engine\n(run_batch.py + theseus-engine)"]
    S2 --> S3["Stage 3: Warehouse & QA\n(build_warehouse.py, audit_warehouse.py, freeze_base_sample.py)"]
    S3 --> S4["Stage 4: Entropy & Hypotheses\n(analyze_entropy.py, evaluate_hypotheses.py, backfill_ai_commits.py)"]
    S4 --> S5["Stage 5: Reports & Publication\n(generate_*_report.py, export_observatory_json.py, publish_dataset.py)"]
    S5 --> S6["Stage 6: Observatory Sync & Frontend\n(sync-warehouse.yml, split-observatory.mjs, public/*.js, deploy-workers.yml)"]
```

---

## L1 · Stage-by-Stage Component Inventory

### Stage 1: Corpus Discovery & Stratification (`theseus-dockyard`)

- `scripts/build_corpus.py`: Executes 15 partitioned GitHub Search queries (`5 language groups × 3 eras`), then batches GraphQL aliases (`50 repos/query`) to fetch SPDX licenses, `diskUsage`, topics, and `latestRelease`. Filters out forks, archives, mirrors, `diskUsage > 500_000 KB`, and list/tutorial repos (`awesome-list`, `roadmap`, `interview`). Outputs `warehouse/corpus_manifest.json` and `warehouse/repos_metadata.parquet`.
- `scripts/ingest_repo_requests.py`: Validates, deduplicates, and stages monthly community `repo-request` GitHub issues.
- `scripts/backfill_missing_metadata.py`: Backfills any null `repos_metadata.parquet` fields from GitHub GraphQL.

### Stage 2: Scraping Orchestrator & Rust Engine (`theseus-dockyard`)

- `scripts/run_batch.py`: Parallel, resumable worker orchestrator reading `corpus_manifest.json`, tracking repo status in SQLite `warehouse/runs.db`, cloning `--bare --single-branch` into ephemeral `scratch/`, invoking `theseus-engine`, and immediately deleting `scratch/<slug>`.
- `engine/src/main.rs`: CLI entry point for `theseus-engine` (`git2` + `rayon` with `vendored-libgit2` / `vendored-openssl`). Walks monthly `YYYY-MM` snapshots (last commit of each month in committer time) with crash/OOM guards (skips binary files, invalid UTF-8, symlinks, submodules, files `> 1 MB` or `> 20,000 lines`). Also exposes `--commit-telemetry-only` for zero-blame commit-header scans.
- `engine/src/classify.rs`: Deterministic file classifier assigning one primary `file_category` (`source`, `test`, `docs`, `config_ci`, `generated_lockfile`, `vendor`, `other`) and normalized `language`.
- `engine/src/deps.rs`: Parses `pyproject.toml`, `requirements*.txt`, `package.json`, `Cargo.toml`, and `go.mod` directly from in-memory `git2::Tree` blobs (re-parsing only when a manifest's blob `Oid` changes).
- `engine/src/license.rs`: Enforces the permissive SPDX allowlist (`MIT`, `Apache-2.0`, `BSD-*`, `ISC`, `CC0-1.0`, `Unlicense`) before retaining raw fossil snippets.
- `engine/src/telemetry.rs`: Captures zero-blame monthly activity (`commits_in_month`, `unique_authors_in_month`, `lines_added_in_month`, `lines_deleted_in_month`, `max_single_commit_files`, `is_bulk_event_suspected`, `bot_commits_in_month`) and `scan_commit_headers` for 9 AI coding agent families + commit hygiene signals.

### Stage 3: Warehouse, Delta Merge & Audits (`theseus-dockyard`)

- `scripts/build_warehouse.py`: Consolidates per-repo `warehouse/raw/<slug>/*.jsonl` and `repos_metadata.parquet` into Zstd-compressed Parquet tables via DuckDB.
- `scripts/merge_warehouse_delta.py`: Merges delta Parquet tables from newly blamed repositories into the base warehouse.
- `scripts/audit_warehouse.py`: Audits scrape completion rates, failure reasons, null invariants, and bulk-event spikes into `warehouse/audit_report.md`.
- `scripts/freeze_base_sample.py`: Freezes completed repositories into Git-tracked `samples/base_sample.json` (and forwards `ai_commits.parquet`) so quarterly and annual reports compare an invariant cohort.
- `scripts/verify_metadata_parity.py`: Parity gate checking metadata consistency across warehouse and release bundles.
- `scripts/doctor.py`: Preflight verifier for `git`, `theseus-engine`, `duckdb`, and `GITHUB_TOKEN` rate limits.

### Stage 4: Statistical Analysis & Hypotheses (`theseus-dockyard`)

- `scripts/analyze_entropy.py`: Pure-Python + DuckDB survival engine computing cohort normalization, half-life interpolation, two-sided Mann-Whitney U tests, and bulk-event sensitivity ablation (`delta_half_life_months`) into `warehouse/entropy_analysis.json`. Supports `--max-snapshot YYYY-MM` to reconstruct historical quarters.
- `scripts/evaluate_hypotheses.py`: Evaluates six pre-specified confirmatory hypotheses (`H1-H6`) at matched 12-month cohort age (`t = 12`) using Mann-Whitney U + Cliff's `delta`, Wilcoxon signed-rank, and Spearman `rho` with Holm-Bonferroni correction (`alpha = 0.05`, `MIN_GROUP_N = 5`) into `warehouse/hypothesis_results.json`.
- `scripts/backfill_ai_commits.py`: Fast zero-blame orchestrator (`git clone --bare --filter=blob:none --single-branch` + `theseus-engine --commit-telemetry-only`) populating `warehouse/ai_commits.parquet`.
- `scripts/warehouse_telemetry.py`: Shared DuckDB telemetry queries consumed by annual reports and Observatory JSON export.
- `queries/analytics.sql`: Saved DuckDB exploratory queries (including `A1-A6` AI-commit cross-table analytics).

### Stage 5: Reporting, JSON Export & Publication (`theseus-dockyard`)

- `scripts/generate_quarterly_report.py`: Generates Q1-Q3 QoQ Markdown reports (`warehouse/reports/report_<quarter>.md`) and 300-DPI SWD PNG charts (`charts/*.png`).
- `scripts/generate_annual_report.py`: Generates the December flagship *The Theseus Index Wrapped* report (`annual_report_<year>.md`) and 300-DPI SWD PNGs (`wrapped_charts/*.png`), including `H1-H6` Q&A and AI-commit figures.
- `scripts/report_templates.py` & `scripts/report_banner.py`: Strict `{{key}}` template renderer (for `templates/quarterly_report.md` and `templates/annual_report.md`) and XML-validated inline `<svg>` masthead banner generator.
- `scripts/export_observatory_json.py` & `scripts/observatory_contract.py`: Exports deterministic, NaN-free Observatory JSON (`observatory_export/index.json` + `repos/*.json`) and enforces byte budgets (`INDEX_MAX_BYTES = 1_500_000`, `TELEMETRY_MAX_BYTES = 200_000`).
- `scripts/publish_dataset.py`: Validates Parquet tables via DuckDB gates and publishes `--zenodo-only` (minting/updating DOI `10.5281/zenodo.25393776`) and `--hf-only` (pushing Parquet + `--include-observatory` to Hugging Face `AsifSayyed/theseus-warehouse`).
- `scripts/update_download_stats.py`: Fetches Hugging Face and Zenodo download counts into `data/download_stats.json` and renders dual-theme README SVGs (`docs/downloads_dark.svg`, `docs/downloads_light.svg`).

### Stage 6: Observatory Frontend & Edge Delivery (`Theseus`)

- `tools/split-observatory.mjs`: Splits monolithic `public/data/observatory/index.json` into `<120 KB` static slices (`global-summary.json`, `languages.json`, `repos-index.json`, `telemetry.json`) so `#global` loads fast and `#explore` lazy-loads.
- `tools/verify-observatory.mjs`: Validates exported Observatory JSON structure and invariants.
- `tools/sweep-repos.mjs`: Pure-JS invariant sweep across all `1,846` `public/data/observatory/repos/*.json` files verifying `processSnapshots()` and `computeSnapshotMetrics()` produce 0 NaNs and 0 crashes.
- `public/` ES6 modules:
  - `app.js`: Hash router (`#global`, `#explore`, `#repo/<slug>`, `#methodology`) and entry point.
  - `api.js`: Cached JSON fetching and snapshot normalization (`processSnapshots`).
  - `theme.js`: Shared Observatory Ephemeris light/dark tokens and formatters.
  - `global.js`: `#global` focal plank-replacement visual, unboxed typographic answers, and progressive `<details>` drill-downs.
  - `explore.js`: `#explore` filterable 1,846-repo directory and scatter map (`Cmd/Ctrl+K` switcher).
  - `chart.js`: `#repo/<slug>` Living Strata D3 stacked area chart, Geological Aging Ramp, Core Sample isolation, and synchronized Commit & Automation Strip.
  - `ui.js`: Temporal HUD, `computeSnapshotMetrics`, tooltips, Relic Chamber (fossils), Declared Dependencies, and legend interaction.
  - `methodology.js`: `#methodology` confirmatory `H1-H6` view.
  - UI primitives: `dock.js`, `line-sidebar.js`, `branched-menu.js`, `swipe-toast.js`, `reactbits.js`.
