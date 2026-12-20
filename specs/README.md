# Theseus Frontend Specs (`specs/`)

> **Goal:** Turn `Asifdotexe/Theseus` into a pure, zero-processing static visualization website ("The Theseus Observatory") fed by `AsifSayyed/theseus-warehouse` (Hugging Face) and `Asifdotexe/theseus-dockyard`.

## Guiding Principles
1. **Zero scraping or git-blame in this repo:** All cloning, Rust `git2` blame, DuckDB aggregation, Parquet building, and report generation live exclusively in [`Asifdotexe/theseus-dockyard`](https://github.com/Asifdotexe/theseus-dockyard).
2. **Data lives outside Git:** `Asifdotexe/Theseus` only stores lightweight exported JSONs needed at runtime by the Cloudflare Workers static site (synced from `AsifSayyed/theseus-warehouse` or exported via CI).
3. **Global + Per-Repo parity:** Move beyond the legacy 6-repo dropdown to a dual-scope experience covering **1,858 base-sample repositories** globally and individually.
4. **Observatory aesthetic, not SaaS dashboard:** Follow [`DESIGN.md`](../DESIGN.md) and [`UI_UX_AUDIT_AND_VISION.md`](../docs/internals/UI_UX_AUDIT_AND_VISION.md): dark astronomical palette (`abyss`, `surface`, `seafoam`, `nebula`, `ember`), `Playfair Display` + `JetBrains Mono`, geological aging color ramp (instead of rainbow modulo hues), and full temporal synchronization when scrubbing.

## Spec Index

| Spec | Scope | Summary |
| :--- | :--- | :--- |
| [01-repo-cleanup-and-excision.md](./01-repo-cleanup-and-excision.md) | Repository Hygiene | Exact list of legacy Python/Rust engine files, raw/state data, tests, and CI workflows to remove, plus `wrangler.jsonc` asset path alignment. |
| [02-data-contract-and-sync.md](./02-data-contract-and-sync.md) | Data & CI Sync | JSON schemas for `index.json`, `telemetry.json`, and `repos/<slug>.json`, gaps to close in `export_observatory_json.py`, and HF-to-Cloudflare sync flow. |
| [03-ui-architecture-and-screens.md](./03-ui-architecture-and-screens.md) | Screens & Navigation | Four-screen architecture: Global Observatory, Corpus Explorer, Per-Repo Observatory, and Methodology/Relics, with URL routing and responsive rules. |
| [04-visualizations-and-metrics-spec.md](./04-visualizations-and-metrics-spec.md) | Charts & Metrics | Concrete visualization types, axes, interactions, and metrics for every Global and Per-Repo view. |
| [05-implementation-roadmap.md](./05-implementation-roadmap.md) | Execution Plan | Phased implementation checklist with acceptance criteria for each milestone. |
