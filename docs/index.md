# The Theseus Index

*Does a codebase remain the same if every line is replaced? A monthly pulse on software entropy across 1,846 stratified open-source repositories.*

---

## Ecosystem at a glance

The project is split into two repositories and two public distribution registries so heavy `git blame` compute never blocks static web delivery.

| Component | Repository / Host | Responsibility |
| :--- | :--- | :--- |
| Data engine (`theseus-dockyard`) | [Asifdotexe/theseus-dockyard](https://github.com/Asifdotexe/theseus-dockyard) | Stratified GitHub corpus discovery, Rust `libgit2` incremental blame (`theseus-engine`), DuckDB/Zstd Parquet warehouse, `H1-H6` hypothesis testing, quarterly/annual reports, and Zenodo/Hugging Face publication. |
| Web observatory (`Theseus`) | [Asifdotexe/Theseus](https://github.com/Asifdotexe/Theseus) | Zero-build static HTML/CSS/Vanilla ES6 + D3.js observatory deployed to Cloudflare Workers (`theseus.asifdotexe.workers.dev`), plus this MkDocs site. |
| Living warehouse | [AsifSayyed/theseus-warehouse](https://huggingface.co/datasets/AsifSayyed/theseus-warehouse) | Public Parquet tables and pre-built Observatory JSON bundles synced monthly. |
| Citable archive | [Zenodo (`10.5281/zenodo.25393776`)](https://zenodo.org/records/25404848) | Immutable quarterly and annual dataset snapshots (20.3M+ rows, Zstd Parquet + checksums). |

---

## High-level flow (`L0`)

```mermaid
flowchart LR
    GH["GitHub Search & GraphQL API"] -->|"build_corpus.py"| DOCK["theseus-dockyard\n(Rust + DuckDB + Python)"]
    DOCK -->|"publish_dataset.py (DOI first)"| ZEN["Zenodo Archive\n(Immutable DOI)"]
    ZEN -->|"publish_dataset.py --hf-only"| HF["Hugging Face Hub\n(theseus-warehouse)"]
    HF -->|"sync-warehouse.yml (09:00 UTC 1st)"| THESEUS["Theseus Repo\n(tools/split-observatory.mjs)"]
    THESEUS -->|"deploy-workers.yml"| CF["Cloudflare Workers\n(Static Observatory)"]
    DOCK -.->|"generate_*_report.py"| BLOG["Eleventy / Obsidian Blog\n(Quarterly & Wrapped)"]
```

For the full multi-tab interactive architecture diagram (L0 overview + 5 drilled-down L1 tabs), open [`theseus-architecture.drawio`](assets/diagrams/theseus-architecture.drawio) in [diagrams.net](https://app.diagrams.net/).

---

## How to read these docs

- Start high-level: [Philosophy](philosophy.md) -> [Architecture](architecture.md) -> [Data flow](data-flow.md)
- Drill into internals: [State machines](state-machines.md) -> [Specifications](specifications.md) -> [Architecture decisions](architecture-decisions.md)
- Run and explore: [Operations & CI/CD](operations.md) -> [User guide](user-guide.md)
