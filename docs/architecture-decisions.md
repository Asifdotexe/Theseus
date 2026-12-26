# Architecture decisions

Chronological record of architectural decisions, rejected alternatives, and failed approaches across `theseus-dockyard` and `Theseus` (distilled from `theseus-dockyard/docs/decision-list.md` and `Theseus` frontend architecture).

---

## 1. Repository split and toolchain

`theseus-dockyard` was spun out from `Theseus` so `public/` stays a lightweight static Observatory UI while the Rust blame engine, corpus scraper, DuckDB/Parquet warehouse, and publishers live in their own repository. In the original monolithic `Theseus` repo, committing `data/state/*.json` and `data/raw/*` into Git caused roughly 58 MB of bloat at just 6 repositories; at 300+ repositories it breaks Git. Sequential Python (`analyse_repository.py`) was replaced by parallel Rust and resumable `run_batch.py`.

To keep fresh-machine setup under five minutes, the engine uses Rust `git2` and `rayon` with `vendored-libgit2` and `vendored-openssl` (requiring zero system C library setup), `uv` instead of Poetry (10-50x faster deterministic lockfiles), embedded DuckDB instead of external database servers, and `justfile` plus `just doctor`.

Hosting the unified MkDocs site in `Theseus` (`docs/` and `mkdocs.yml`) keeps `theseus-dockyard/docs/` focused on backend operator runbooks while giving the project a unified GitHub Pages URL (`asifdotexe.github.io/Theseus/`) without triggering `Theseus`'s `.py`/`.rs` Cloudflare Workers hygiene ban.

---

## 2. Blame capture and data contracts

Running `git blame` across 1,846+ repositories is too expensive to re-run for missed columns, so `theseus-engine` captures taxonomy, cohorts, activity, dependencies, and license-safe fossils in a single commit walk.

Counting all non-binary files mixed `Cargo.lock`, `package-lock.json`, and `CHANGELOG.md` into source survival. `engine/src/classify.rs` assigns a deterministic `file_category` so `generated_lockfile` and `vendor` are tracked separately from core source survival. Mixed pre-2025 quarterly and 2025+ monthly axes were also standardized on uniform monthly snapshots (`YYYY-MM`).

A duplicate `compute_snapshot_activity` pass was removed (`a0f0d95`), and `deps.rs` parses `pyproject.toml`, `requirements*.txt`, `package.json`, `Cargo.toml`, and `go.mod` directly from in-memory `git2::Tree` blobs (re-parsing only when the blob `Oid` changes). `fossils.content` is stripped by default for Hugging Face and Zenodo, retaining snippets only for permissive SPDX allowlisted repositories.

---

## 3. Stratified corpus and fault-tolerant scraping

Scraping only top-starred repositories over-represents recent web frameworks, so `build_corpus.py` uses a 15-bucket stratified corpus (`5 languages x 3 eras`). To avoid exhausting GitHub's 5,000 pts/hr REST quota, it runs 15 partitioned Search queries followed by batched GraphQL aliases (`50 repos/query`), using roughly 6 GraphQL calls per 300 repositories.

Treeless/blobless clones (`--filter=blob:none`) forced `libgit2` `blame_file` to fetch historical blobs over the network one by one, making blame 10-50x slower. Instead, `run_batch.py` runs `git clone --bare --single-branch` into `scratch/` (saving ~40% disk) and deletes the clone immediately after `theseus-engine` finishes.

Repo-level-only checkpointing lost hours of work on large-repo timeouts. `theseus-engine` saves per-month `.json.zst` checkpoints and `scrape.yml` passes `run_id` batons across 6-hour runner limits (`workers=1`, `threads=4`, `timeout=3600s`, `345m` runner cap).

---

## 4. Warehouse, frozen cohort, and publication

`analyze_entropy.py` implements cohort normalization, half-life interpolation, and Mann-Whitney U tests in pure Python and DuckDB without heavy `scipy` or `lifelines` dependencies. `samples/base_sample.json` is frozen in Git so newly scraped repositories do not shift panel composition between quarterly and annual editions.

Local Windows uploads of the 26 MB `snapshots.parquet` file hit `429` and `Errno 10053` connection aborts. The release pipeline was split into sequential datacenter workflows: `publish_zenodo.yml` (`--zenodo-only`) mints or updates the Zenodo DOI (`10.5281/zenodo.25393776`) first, then triggers `publish_huggingface.yml` (`--hf-only`) to push Parquet tables and `observatory_export/` to `AsifSayyed/theseus-warehouse`.

For AI-commit attribution, `theseus-engine --commit-telemetry-only` scans commit headers via pure `revwalk()` (zero trees, zero blobs, zero `git blame`) for 9 AI coding agent families into `ai_commits.parquet`.

---

## 5. Visualization, reports, and static frontend

Grey `ggplot` defaults and inconsistent `.svg` charts were replaced with 300-DPI PNG-only Storytelling with Data (SWD) charts: white `#FFFFFF` canvases, left-aligned takeaway titles, `place_direct_labels` de-collision, and `theseus-seal.png` watermarks. Report generation was split into `generate_quarterly_report.py` (QoQ) and `generate_annual_report.py` (multi-decade Wrapped + `H1-H6`), backed by editable `templates/*.md` files and `report_templates.py` failing fast on unresolved `{{key}}` placeholders.

On the frontend, `Theseus/tools/split-observatory.mjs` splits `index.json` so `#global` loads under 120 KB upfront while `#explore` and `#repo/<slug>` lazy-load, validated on every push by `tools/sweep-repos.mjs` across all 1,846 repositories.
