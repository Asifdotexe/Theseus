# 01 — Repository Cleanup & Processing Excision

## Objective
Remove all data collection, git-blame processing, Rust/Python engine code, and raw/intermediate state from `Asifdotexe/Theseus` so the repository contains **only** the static frontend (`public/`), visualization runtime data, deployment config (`wrangler.jsonc`), and documentation.

---

## 1. Remove (Legacy Processing, Engine & Raw State)

### Directories to Delete
| Path | Reason for Removal | Canonical Home |
| :--- | :--- | :--- |
| `engine/` | Legacy Rust `git2` blame crate and `target/` build artifacts | `theseus-dockyard/engine/` |
| `scripts/` | Legacy Python pipeline (`analyse_repository.py`, `_blame.py`, `_data_io.py`, `_utils.py`, `add_fossils.py`, `cleanup_data.py`, `run_pipeline.py`, `workflow.py`, `update_index_date.py`) | `theseus-dockyard/scripts/` |
| `tests/` | Python unit/benchmark tests for the excised scraping engine (`test_analyse_repository.py`, `test_data_integrity.py`, `test_run_pipeline.py`, `test_truthset_benchmark.py`) | `theseus-dockyard/tests/` |
| `data/raw/` | Legacy raw per-repo blame dumps | `theseus-warehouse` (HF Parquet) |
| `data/state/` | Legacy 6-repo incremental state (`claude-code_state.json`, `fastapi_state.json`, etc.) | `theseus-dockyard` (`runs.db` + `.json.zst`) |
| `data/processed/` | Legacy 6-repo `*_graph.json` files superseded by `data/observatory/` | `data/observatory/` |
| `public/data/processed/` | Duplicate legacy 6-repo `*_graph.json` files | Replaced by `public/data/observatory/` |

### Root Files to Delete
| File | Reason for Removal |
| :--- | :--- |
| `pyproject.toml`, `poetry.lock` | Python dependency management for the excised pipeline |
| `.pre-commit-config.yaml` | Python/Rust pre-commit hooks |
| `Makefile`, `Taskfile.yml` | Legacy engine/pipeline task runners |
| `theseus.config.json`, `.theseus.config.json.swp` | Legacy 6-repo manifest (superseded by `index.json`); also remove `public/theseus.config.json` once `api.js` reads `index.json` |
| `docs/internals/benchmark_pipeline.py` | Legacy Python engine benchmark script |

### GitHub Workflows to Replace
Delete all three legacy workflows in `.github/workflows/`:
- `theseus-engine.yml` (ran Rust/Python scraping)
- `unit-tests.yml` (ran `pytest` on excised `scripts/` and `tests/`)
- `update-fossils.yml` (ran fossil extraction)

Replace with two lightweight workflows:
1. **`sync-warehouse.yml`** (monthly cron + `workflow_dispatch`): pulls the latest observatory JSON bundle from `AsifSayyed/theseus-warehouse` (or runs `export_observatory_json.py` in a temporary step if exporting from Parquet) into `public/data/observatory/`, commits/PRs if changed.
2. **`deploy-workers.yml`** (on push to `main`): runs frontend lint/smoke check and deploys `public/` via `wrangler deploy`.

---

## 2. Keep & Align (Visualization & Static Assets)

| Path | Role |
| :--- | :--- |
| `public/index.html`, `public/style.css`, `public/app.js`, `public/api.js`, `public/chart.js`, `public/ui.js` | Static web observatory application (refactored per Specs 03–04) |
| `public/vendor/d3.v7.min.js` | Vendored D3 v7 runtime |
| `public/assets/`, `public/manifest.json`, `public/robots.txt`, `public/sitemap.xml`, `public/llms*.txt` | Static branding, SEO, and PWA metadata |
| `wrangler.jsonc` | Cloudflare Workers static asset config (`"assets": { "directory": "public" }`) |
| `DESIGN.md`, `PRODUCT.md`, `README.md`, `LICENSE`, `docs/` | Design tokens, product vision, and user-facing docs |
| `specs/` | Spec-driven architecture & UI roadmap |

### Critical `wrangler.jsonc` Alignment
Currently `wrangler.jsonc` serves `"directory": "public"`, while the exported observatory JSONs sit at root `data/observatory/` (outside `public/`).
- **Fix:** Store/sync the runtime observatory bundle directly under `public/data/observatory/` (or copy `data/observatory/` -> `public/data/observatory/` in a build step and `.gitignore` large generated duplicates if synced via CI). Keeping `public/data/observatory/index.json` + `public/data/observatory/repos/<slug>.json` guarantees Cloudflare Workers Assets serves every JSON with zero server code.
- **Scale note:** With ~1,858 repo JSONs, verify total asset count and file size against Cloudflare Workers Assets limits (20,000 files max, 25 MiB per file). 1,858 files (~5–25 KB each) is well under the 20,000-file cap.
