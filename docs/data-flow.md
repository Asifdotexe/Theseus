# Data flow and artifact map

End-to-end map of where data enters `theseus-dockyard`, how it is transformed into Zstd Parquet and Observatory JSON, and how it reaches `Theseus` on Cloudflare Workers.

---

## End-to-end pipeline

```mermaid
flowchart TD
    GH["GitHub Search & GraphQL API"] -->|"build_corpus.py"| MANIFEST["warehouse/corpus_manifest.json"]
    GH -->|"build_corpus.py"| META["warehouse/repos_metadata.parquet"]

    MANIFEST -->|"run_batch.py + theseus-engine"| SCRATCH["scratch/ bare clones (ephemeral)"]
    SCRATCH -->|"rm -rf immediately"| RAW["warehouse/raw/*.jsonl + state/*.json.zst + runs.db"]

    RAW -->|"build_warehouse.py"| PARQUET["Zstd Parquet Warehouse\n(snapshots, snapshot_activity, dependencies, fossils_metadata, ai_commits)"]
    META -->|"build_warehouse.py"| PARQUET
    PARQUET -->|"audit_warehouse.py"| AUDIT["warehouse/audit_report.md"]

    SAMPLE["samples/base_sample.json\n(frozen in Git)"] -.->|"default cohort filter"| PARQUET

    PARQUET -->|"analyze_entropy.py"| ENTROPY["warehouse/entropy_analysis.json"]
    PARQUET -->|"evaluate_hypotheses.py"| HYP["warehouse/hypothesis_results.json"]

    PARQUET -->|"generate_quarterly_report.py"| QREP["warehouse/reports/report_YYYY_QN.md + charts/*.png"]
    PARQUET -->|"generate_annual_report.py"| AREP["warehouse/reports/annual_report_YYYY.md + wrapped_charts/*.png"]

    PARQUET -->|"export_observatory_json.py"| UI["warehouse/observatory_export/\n(index.json + repos/*.json)"]
    ENTROPY -->|"export_observatory_json.py"| UI
    PARQUET -->|"publish_dataset.py"| PUB["Zenodo DOI -> Hugging Face\n(AsifSayyed/theseus-warehouse)"]
    UI -->|"--include-observatory"| PUB

    PUB -->|"sync-warehouse.yml"| SLICE["Theseus/public/data/observatory/\n(split-observatory.mjs)"]
    SLICE -->|"deploy-workers.yml"| CF["Cloudflare Workers"]
```

---

## Artifact routing table

| Stage / Script | Reads | Writes | Tracked in Git? | Downstream Consumer |
| :--- | :--- | :--- | :--- | :--- |
| `scripts/build_corpus.py` | GitHub Search + GraphQL API | `warehouse/corpus_manifest.json`, `warehouse/repos_metadata.parquet` | No (`warehouse/` ignored) | `run_batch.py`, `build_warehouse.py` |
| `scripts/run_batch.py` + `theseus-engine` | `corpus_manifest.json`, bare clones in `scratch/` | `warehouse/raw/<slug>/*.jsonl`, `warehouse/state/<slug>.json.zst`, `warehouse/runs.db` | No | `build_warehouse.py` (`scratch/` deleted after each repo) |
| `scripts/backfill_ai_commits.py` | `samples/base_sample.json`, blobless bare clones | `warehouse/ai_commits.parquet` | No | `queries/analytics.sql`, `generate_annual_report.py` |
| `scripts/build_warehouse.py` | `warehouse/raw/`, `repos_metadata.parquet` | `snapshots.parquet`, `snapshot_activity.parquet`, `dependencies.parquet`, `fossils_metadata.parquet` (+ optional `fossils_permissive.parquet`) | No | All analysis, report, export, and publish scripts |
| `scripts/audit_warehouse.py` | Parquet tables, `runs.db` | `warehouse/audit_report.md` | No | Operator QA before reporting/publishing |
| `scripts/freeze_base_sample.py` | `warehouse/runs.db`, `repos_metadata.parquet` | `samples/base_sample.json` | **Yes** | Default cohort filter for all quarterly & annual reports |
| `scripts/analyze_entropy.py` | `snapshots.parquet`, `snapshot_activity.parquet`, `base_sample.json` | `warehouse/entropy_analysis.json` | No | `generate_quarterly_report.py`, `export_observatory_json.py` |
| `scripts/evaluate_hypotheses.py` | `snapshots.parquet`, `snapshot_activity.parquet`, `base_sample.json` | `warehouse/hypothesis_results.json` | No | `generate_annual_report.py` (`H1-H6`), `export_observatory_json.py` |
| `scripts/generate_quarterly_report.py` | Parquet tables, `base_sample.json` | `warehouse/reports/report_<quarter>.md`, `charts/*.png` | No | Eleventy / Obsidian blog (Q1-Q3 QoQ) |
| `scripts/generate_annual_report.py` | Parquet tables, `base_sample.json`, `ai_commits.parquet` | `warehouse/reports/annual_report_<year>.md`, `wrapped_charts/*.png` | No | Eleventy / Obsidian blog (Dec 31 Wrapped) |
| `scripts/export_observatory_json.py` | Parquet tables, `entropy_analysis.json`, `runs.db` | `warehouse/observatory_export/index.json`, `repos/<slug>.json` | No | Hugging Face `theseus-warehouse` → `Theseus/public/data/observatory/` |
| `scripts/publish_dataset.py` | Validated `*.parquet` tables (+ optional `observatory_export/`) | Zenodo Deposition (DOI) + Hugging Face Dataset | No | External researchers & `Theseus` monthly sync |
| `Theseus/tools/split-observatory.mjs` | `public/data/observatory/index.json` | `global-summary.json`, `languages.json`, `repos-index.json`, `telemetry.json` | **Yes** (PR via `sync-warehouse.yml`) | `Theseus/public/api.js` |

---

## Eleventy / Obsidian Report Handoff

When publishing a generated report from `theseus-dockyard` to a blog repository:

1. Copy `warehouse/reports/report_<quarter>.md` (or `annual_report_<year>.md`) into the posts folder.
2. Copy `warehouse/reports/charts/*.png` (or `wrapped_charts/*.png`) into `assets/notes_assets/<post-slug>/`.
3. Pass `--asset-prefix ../assets/notes_assets/<post-slug>` during generation so image links resolve without manual edits.
