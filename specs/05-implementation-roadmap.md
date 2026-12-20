# 05 — Phased Implementation Roadmap

## Phase 1: Repository Cleanup & Asset Alignment (`Asifdotexe/Theseus`)
- [x] Delete legacy processing directories: `engine/`, `scripts/`, `tests/`, `data/raw/`, `data/state/`, `data/processed/`, `public/data/processed/`.
- [x] Delete legacy config/build files: `pyproject.toml`, `poetry.lock`, `.pre-commit-config.yaml`, `Makefile`, `Taskfile.yml`, root `theseus.config.json`, `public/theseus.config.json`, `docs/internals/benchmark_pipeline.py`.
- [x] Remove `.github/workflows/{theseus-engine,unit-tests,update-fossils}.yml`.
- [x] Move/sync `data/observatory/` into `public/data/observatory/` so `wrangler.jsonc` (`assets.directory = "public"`) serves `index.json` and `repos/*.json` directly.
- [x] Add `sync-warehouse.yml` and `deploy-workers.yml` GitHub Actions workflows.
- [x] **Verification:** `wrangler dev` serves `public/index.html` and `/data/observatory/index.json` with HTTP 200 and zero Python/Rust files remaining in the repo.

## Phase 2: Data Contract Upgrade (`Asifdotexe/theseus-dockyard`)
- [ ] Extend `scripts/export_observatory_json.py` to:
  - Include `strata` (`author_year -> line_count` map) in each `repos/<slug>.json` timeline entry.
  - Join `ai_commits.parquet` onto `repos/<slug>.json` (`ai_commits`, `bot_commits`) and `index.json.repos[]` (`latest_ai_share`, `latest_bot_share`).
  - Export `telemetry.json` containing Wrapped/annual metrics (`language_shifts`, `bot_share_monthly`, `retention_by_size`, `top_packages`, `package_movers`, `stack_migrations`, `dependency_bloat`, `hypotheses`, `ai_telemetry`).
- [ ] **Verification:** `uv run pytest` passes in `theseus-dockyard` and generates valid `index.json`, `telemetry.json`, and 1,858 `repos/<slug>.json` files.

## Phase 3: Global Observatory & Corpus Explorer (`Asifdotexe/Theseus`)
- [x] Implement hash router (`#global`, `#explore`, `#repo/<slug>`, `#methodology`) and persistent top Observatory bar + `Cmd/Ctrl+K` quick repo jump.
- [x] Build `#global` views: Survival Curves (Category/Era/Language), Language Shifts, Retention Slopegraph, Ecosystem Migrations (Python/JS/Rust/Go tabs), Dependency Bloat, and AI/Bot Telemetry charts.
- [x] Build `#explore` view: multi-facet filter bar, sortable 1,858-repo table, and optional log-scale Corpus Scatter Map.
- [x] Build `#methodology` view: H1–H6 Diverging Scorecard with expandable method drawers, definitions table, and Zenodo/HF links.

## Phase 4: Per-Repo Observatory Upgrade (`Asifdotexe/Theseus`)
- [ ] Replace rainbow modulo palette in `public/chart.js` with the Geological Aging Ramp.
- [ ] Implement synchronized Temporal HUD in `public/ui.js` so scrubbing updates all repo metrics to the hovered month.
- [ ] Add Core Sample year-layer isolation interaction on The Living Strata chart.
- [ ] Add synchronized Commit & Automation Strip (`commits_in_month`, `ai_commits`, `bot_commits`, `unique_authors_in_month`, `is_bulk_event_suspected`).
- [ ] Upgrade Relic Chamber cards (using `fossils[]` metadata + GitHub line links) and Declared Dependencies panel.
- [ ] Remove legacy "Request a repository" form and bloated SEO FAQ accordion from the main reading flow.

## Phase 5: Verification & Launch
- [ ] Test responsive layouts (desktop, tablet, mobile) and `prefers-reduced-motion`.
- [ ] Verify keyboard navigation (`Cmd/Ctrl+K`, tab order, aria labels) and Lighthouse accessibility/performance.
- [ ] Deploy to Cloudflare Workers (`wrangler deploy`) and verify all 4 screens against live `public/data/observatory/` JSONs.
