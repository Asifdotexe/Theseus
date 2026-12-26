# Operations, Local Setup & CI/CD

How to run both repositories locally and how the automated GitHub Actions pipelines coordinate across them.

---

## Local Development

### `Theseus` (Web Observatory & Docs)

Serve `public/` with any static HTTP server (ES modules require HTTP):

```bash
git clone https://github.com/Asifdotexe/Theseus.git
cd Theseus
python -m http.server 8000 --directory public
```

Preview Cloudflare Workers locally:

```bash
npx wrangler dev
```

Preview this documentation site locally (using `uv` and Zensical, keeping zero Python files in `Theseus`):

```bash
uv run --with zensical zensical serve
```

Run Observatory verification checks:

```bash
node tools/verify-observatory.mjs
node tools/sweep-repos.mjs
```

### `theseus-dockyard` (Data Engine & Warehouse)

```bash
git clone https://github.com/Asifdotexe/theseus-dockyard.git
cd theseus-dockyard
cp .env.example .env
just setup    # uv sync + cargo build --release
just doctor   # verify git, theseus-engine, duckdb, GITHUB_TOKEN
just test     # cargo test + pytest
```

Common `justfile` recipes: `just corpus`, `just scrape`, `just warehouse`, `just audit`, `just analyze`, `just report`, `just wrapped`, `just export-ui`, `just publish-dry-run`, `just analytics`, `just lint`.

---

## GitHub Actions Workflows (Both Repositories)

### `theseus-dockyard/.github/workflows/`

| Workflow | Trigger | Purpose |
| :--- | :--- | :--- |
| `ci.yml` | Push / PR | Runs Rust (`cargo test`, `fmt`, `clippy`) and Python (`pytest`, `ruff`) checks. |
| `scrape.yml` | Monthly (`0 2 1 * *`) + manual | Matrix-sharded corpus discovery + `run_batch.py` (`3600s` per-repo timeout, `345m` runner cap, `run_id` baton passing) → exports `observatory_export/` and syncs to Hugging Face. |
| `ingest_repo_requests.yml` | Scheduled / manual | Runs `ingest_repo_requests.py` on community `repo-request` issues. |
| `publish_zenodo.yml` | Quarterly (`0 6 1 1,4,7,10 *`) & Annual (`0 6 31 12 *`) | Runs `publish_dataset.py --zenodo-only --auto-zenodo-record` to mint/update the Zenodo DOI, then dispatches `publish_huggingface.yml`. |
| `publish_huggingface.yml` | Dispatched by `publish_zenodo.yml` / manual | Runs `publish_dataset.py --hf-only --include-observatory` with the minted Zenodo DOI. |
| `update_downloads.yml` | Weekly / manual | Runs `update_download_stats.py` to refresh Hugging Face & Zenodo download badges/SVGs in `README.md`. |

### `Theseus/.github/workflows/`

| Workflow | Trigger | Purpose |
| :--- | :--- | :--- |
| `sync-warehouse.yml` | Monthly (`0 9 1 * *`, 7h after `scrape.yml`) + manual | Clones `AsifSayyed/theseus-warehouse`, copies observatory JSON into `public/data/observatory/`, runs `tools/split-observatory.mjs`, validates JSON with `jq`, and opens PR `sync/observatory-bundle`. |
| `ci.yml` | Push / PR to `main` | Enforces zero `*.py`/`*.rs` hygiene, validates observatory JSONs, runs `node --check` on `public/*.js` & `tools/*.mjs`, runs `tools/sweep-repos.mjs` across 1,846 repos, and dry-runs `wrangler deploy`. |
| `deploy-workers.yml` | Push to `main` | Re-verifies static assets & zero `.py`/`.rs` hygiene, then deploys `public/` to Cloudflare Workers via `wrangler-action`. |
| `deploy-pages.yml` | Push to `main` (`docs/**`, `mkdocs.yml`) | Builds this documentation site with Zensical (`zensical build --strict`) and deploys to GitHub Pages. |
