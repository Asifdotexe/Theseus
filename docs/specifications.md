# Low-Level Specifications

Data schemas, deterministic taxonomies, Observatory JSON contracts, and confirmatory hypothesis specifications.

---

## 1. Stratified Corpus Matrix (`build_corpus.py`)

Any target corpus size `N` (default `300`, scaled up to `2,000`) is partitioned across 15 `Language × Era` buckets using largest-remainder rounding:

| `stratum_language` | Total Share | `pre_2018` (`<= 2018`) | `2019_2022` | `2023_2026` (`>= 2023`) |
| :--- | :---: | :---: | :---: | :---: |
| `python` | 25.0% | 8.33% | 8.33% | 8.33% |
| `typescript_js` | 25.0% | 8.33% | 8.33% | 8.33% |
| `rust` | 20.0% | 5.00% | 6.67% | 8.33% |
| `go` | 20.0% | 6.67% | 6.67% | 6.67% |
| `systems` (`C`, `C++`, `Java`) | 10.0% | 5.00% | 3.33% | 1.67% |

Pre-clone API filters exclude forks, archives, mirrors, `diskUsage > 500_000` KB (~500 MB), `primaryLanguage == null`, and list/tutorial topics (`awesome-list`, `roadmap`, `interview`). All repositories must have `pushed_at` within 90 days of sampling.

---

## 2. Deterministic File Taxonomy (`engine/src/classify.rs`)

Every tracked file is assigned exactly one `file_category`:

- `source`: Application and library source code (used for core code-entropy survival curves).
- `test`: Test suites and fixtures.
- `docs`: Markdown, reStructuredText, and documentation files.
- `config_ci`: CI workflows, build manifests, and configuration files.
- `generated_lockfile`: Lockfiles (`Cargo.lock`, `package-lock.json`, `uv.lock`, etc.), tracked for transparency and excluded from core source survival.
- `vendor`: Vendored third-party code, tracked and excluded from core source survival.
- `other`: Uncategorized non-binary text files.

Crash/OOM guards in `engine/src/main.rs` skip binary files, invalid UTF-8, symlinks (`EntryMode::Link`), submodules (`ObjectType::Commit`), and files exceeding `1 MB` or `20,000 lines`.

---

## 3. Parquet Warehouse Tables (`build_warehouse.py`)

| Table | Contents |
| :--- | :--- |
| `repos_metadata.parquet` | 22 columns: `repo_id`, `url`, `default_branch`, `spdx_id`, `license_name`, `primary_language`, `era_cohort`, `stratum_language`, `created_at`, `pushed_at`, `stargazer_count`, `fork_count`, `watchers_count`, `is_fork`, `is_archived`, `is_mirror`, `disk_usage_kb`, `topics`, `latest_release_tag`, `latest_release_at`, `description`, `collected_at`. |
| `snapshots.parquet` | Monthly (`YYYY-MM`) line-age cohort counts by `file_category` and `language`. |
| `snapshot_activity.parquet` | Zero-blame monthly telemetry: `commits_in_month`, `unique_authors_in_month`, `lines_added_in_month`, `lines_deleted_in_month`, `files_changed_from_prev`, `max_single_commit_files`, `is_bulk_event_suspected` (`>30%` of `source` files in one commit), `bot_commits_in_month` (`[bot]`, `dependabot`, `renovate`). |
| `dependencies.parquet` | Declared direct dependencies parsed from `pyproject.toml`, `requirements*.txt`, `package.json`, `Cargo.toml`, and `go.mod` across `pypi`, `npm`, `cargo`, `go` (re-parsed only when blob `Oid` changes). |
| `fossils_metadata.parquet` | Oldest surviving lines of code (`content` stripped by default; optional `fossils_permissive.parquet` populates snippets only for `MIT`, `Apache-2.0`, `BSD-*`, `ISC`, `CC0-1.0`, `Unlicense`). |
| `ai_commits.parquet` | Zero-blame commit-header telemetry (`scan_commit_headers`): 9 AI agent families (`claude`, `copilot`, `cursor`, `codex`, `gemini`, `devin`, `aider`, `coderabbit`, etc.), `Co-authored-by:` trailers, conventional commits, reverts, squash, signed, weekend/late-night, and burst metrics. |

---

## 4. Observatory JSON Contract (`observatory_contract.py` & `split-observatory.mjs`)

`export_observatory_json.py` enforces strict bounds before writing:
- **Zero `NaN` / `Infinity`**: Recursively rejected by `validate_no_nan_or_inf()`.
- **Byte budgets**: `INDEX_MAX_BYTES = 1_500_000` (1.5 MB) for `index.json`; `TELEMETRY_MAX_BYTES = 200_000` (200 KB) for `telemetry.json`.
- **Static slices (`tools/split-observatory.mjs`)**: Splits `index.json` into `<120 KB` upfront `global-summary.json` (curves trimmed to `age_months <= 120` and rounded to 4 decimals), `languages.json`, `repos-index.json`, and `telemetry.json`.

---

## 5. Confirmatory hypotheses (`evaluate_hypotheses.py`, `H1-H6`)

Evaluated at matched 12-month cohort age (`t = 12`) with Holm-Bonferroni correction (`alpha = 0.05`, `MIN_GROUP_N = 5`):

| ID | Question | Test |
| :--- | :--- | :--- |
| `H1` | Does AI-era code (`2023-2026`) turn over faster than pre-LLM code (`2019-2022`)? | Mann-Whitney U + Cliff's `delta` |
| `H2` | Do test suites and CI configs (`test + config_ci`) outlast application `source` code? | Wilcoxon signed-rank |
| `H3` | Do repositories with larger contributor teams churn code faster? | Spearman `rho` |
| `H4` | Does code in large codebases (`>=100k` lines) survive longer than in small repos (`<10k`)? | Mann-Whitney U + Cliff's `delta` |
| `H5` | Do statically typed languages outlast dynamically typed languages? | Mann-Whitney U + Cliff's `delta` |
| `H6` | Does higher automated bot commit share correlate with lower source survival? | Spearman `rho` |
