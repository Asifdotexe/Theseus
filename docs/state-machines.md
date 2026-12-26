# State Machines & Resumability

Because blaming 1,846+ multi-decade repositories exceeds single GitHub Actions runner limits (6 hours), `theseus-dockyard` and `Theseus` rely on explicit, resumable state machines.

---

## 1. Repository Scrape Lifecycle (`runs.db` + `.json.zst`)

`scripts/run_batch.py` tracks each repository in SQLite (`warehouse/runs.db`) while `theseus-engine` checkpoints completed months in `warehouse/state/<slug>.json.zst`:

```mermaid
stateDiagram-v2
    [*] --> Pending: corpus_manifest.json
    Pending --> Cloning: Acquire worker slot
    Cloning --> Blaming: git clone --bare --single-branch into scratch/
    Blaming --> Checkpointing: Month YYYY-MM complete
    Checkpointing --> Blaming: Next month
    Blaming --> TimeoutOrError: Exceeds timeout_sec or runner cap (345m)
    TimeoutOrError --> PartialSaved: Flush .json.zst + runs.db (status=failed/partial)
    PartialSaved --> Blaming: Resume next run (--resume-run-id)
    Blaming --> Completed: All months finished
    Completed --> Cleanup: rm -rf scratch/<slug>
    Cleanup --> [*]: status=completed in runs.db
    Completed --> Blaming: Monthly schedule (--refresh-completed)
```

### Timeout & Concurrency Escalation

Large 10+ year repositories caused CPU contention and timeouts under early defaults, leading to three calibrated configurations:

| Phase | `workers` | `threads_per_worker` | `timeout_sec` | Runner Cap | Purpose |
| :--- | :---: | :---: | :---: | :---: | :--- |
| Initial default | `4` | `2` | `900s` (15m) | n/a | Small/medium repos; contended on 10+ yr histories. |
| 300-repo CI | `1` | `4` | `2400s` (40m) | n/a | Eliminated multi-process contention; gave each repo 4 Rayon threads. |
| 2,000-repo CI | `1` | `4` | `3600s` (60m) | `345m` | `effective_timeout = min(timeout_sec, remaining)` guarantees clean `runs.db` & artifact flush before 6h runner kill. |

---

## 2. CI Baton Passing (`scrape.yml`)

On monthly schedules (`0 2 1 * *`), `scrape.yml` automatically resolves the latest successful `scrape.yml` `databaseId` as `resume_run_id` and sets `refresh_completed=true`. Matrix shards download prior `runs.db` and `state/*.json.zst` artifacts, process only new months or previously failed/unseen repos, and upload merged Parquet + Observatory JSONs.

---

## 3. Release Pipeline State (`publish_zenodo.yml` → `publish_huggingface.yml`)

```mermaid
stateDiagram-v2
    [*] --> Validate: DuckDB pre-upload gates
    Validate --> ZenodoDraft: --zenodo-only (--auto-zenodo-record)
    ZenodoDraft --> DOIMinted: Publish new version (10.5281/zenodo.25393776)
    DOIMinted --> HFSync: Trigger publish_huggingface.yml with minted DOI
    HFSync --> [*]: Push Parquet + observatory_export/ to AsifSayyed/theseus-warehouse
```

Splitting Zenodo and Hugging Face into sequential datacenter-runner workflows prevents local Windows `429` / `Errno 10053` upload aborts and guarantees the Hugging Face dataset card always cites the newly minted Zenodo DOI.

---

## 4. Observatory Frontend Routing & Lazy State (`Theseus/public/app.js`)

`Theseus` uses hash-based routing (`#global`, `#explore`, `#repo/<slug>`, `#methodology`) with progressive disclosure:

- Initial load fetches only `global-summary.json` (`<120 KB`), avoiding the full monolithic `index.json`.
- `#explore` lazy-loads `repos-index.json` and `languages.json`.
- `#repo/<slug>` lazy-loads `repos/<slug>.json`, normalizes snapshots via `processSnapshots()`, and renders `<details class="obs-drilldown">` charts only when opened.
