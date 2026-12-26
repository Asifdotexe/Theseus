<div align="center">
  <img src="public/assets/theseus_favicon.png" alt="Ship of Theseus Logo" width="120" />
  <h1>Ship of Theseus</h1>
  <p><i>Does a codebase remain the same if every line is replaced? A monthly pulse on software entropy.</i></p>
  <p>
    <a href="https://theseus.asifdotexe.workers.dev/"><img src="https://img.shields.io/badge/Live-observatory-2EA44F?style=flat&logo=cloudflare&logoColor=white" alt="Live site"></a>
    <a href="https://asifdotexe.github.io/Theseus/"><img src="https://img.shields.io/badge/Docs-Zensical-101B26?style=flat&logo=readthedocs&logoColor=white" alt="Documentation"></a>
    <img src="https://img.shields.io/badge/Vanilla_JS-ES6-F7DF1E?style=flat&logo=javascript&logoColor=black" alt="Vanilla JS">
    <img src="https://img.shields.io/badge/Visualization-D3.js-4A7FB5?style=flat&logo=d3dotjs&logoColor=white" alt="D3.js">
    <img src="https://img.shields.io/badge/Deploy-Cloudflare_Workers-FF6B35?style=flat&logo=cloudflare&logoColor=white" alt="Cloudflare Workers">
  </p>
</div>

---

`Theseus` is the visualization layer of [The Theseus Index](https://github.com/Asifdotexe/theseus-dockyard), an interactive observatory that shows how much of a repository's original code survives over time. A stacked area chart tracks line-age cohorts across 1,846 stratified open-source repositories. The site also flags fossils (the oldest surviving lines of code) and works through the project's confirmatory hypotheses.

The site is static HTML, CSS, vanilla JavaScript, and D3.js. There is no build step.

## The philosophy

The Ship of Theseus is a thought experiment: if you replace every wooden plank on a ship, is it still the same ship?

Software projects do this constantly. A repository can live for decades. The original developers leave, architectures shift, and eventually, the last line of the original commit is deleted. But the repo keeps its name and URL.

This project visualizes that process. It measures codebase churn by tracking when lines of code were written and how long they survive, so you can:

- See how quickly a codebase is turning over. A stable architecture holds onto old code, while a frantic rewrite shows a sudden drop.
- Find the "fossils": the oldest surviving lines of code that somehow escaped refactoring.
- Look at the history of frameworks like React or Django to see exactly when major rewrites actually shipped.

## The ecosystem

This repository only renders data. The data itself lives elsewhere:

| Component | What it does | Link |
| :--- | :--- | :--- |
| `theseus-dockyard` | Data engine: Rust `libgit2` blame pipeline, corpus scraping, DuckDB/Parquet warehouse, hypothesis evaluation, publication | [github.com/Asifdotexe/theseus-dockyard](https://github.com/Asifdotexe/theseus-dockyard) |
| `theseus-warehouse` | Released dataset: Parquet tables + pre-built observatory JSON bundles | [huggingface.co/datasets/AsifSayyed/theseus-warehouse](https://huggingface.co/datasets/AsifSayyed/theseus-warehouse) |
| Zenodo archive | Versioned, citable snapshot of the dataset (20.3M rows, Zstd Parquet + checksums) | [zenodo.org/records/25404848](https://zenodo.org/records/25404848) |

Monthly flow: `theseus-dockyard` publishes to Hugging Face, the `sync-warehouse` workflow pulls the observatory bundle into `public/data/observatory/`, and the site deploys to Cloudflare Workers.

## Where to start

| Goal | Link |
| :--- | :--- |
| Explore the observatory | [theseus.asifdotexe.workers.dev](https://theseus.asifdotexe.workers.dev/) |
| Understand the data pipeline | [theseus-dockyard docs](https://github.com/Asifdotexe/theseus-dockyard/tree/main/docs) |
| Download the dataset | [Hugging Face / Zenodo](https://zenodo.org/records/25404848) |

## Local development

Serve the `public` directory with any static HTTP server (ES modules require it):

```bash
git clone https://github.com/Asifdotexe/Theseus.git
cd Theseus
python -m http.server 8000 --directory public
```

Then open `http://localhost:8000`. To preview the Cloudflare Workers deployment locally:

```bash
npx wrangler dev
```

CI validates the observatory JSON, syntax-checks every JS module, runs a 1,846-repo invariant sweep (`tools/sweep-repos.mjs`), and dry-runs the Wrangler deploy on every push.

## Repository layout

- `public/`: the whole site, from `index.html` and the ES modules (`app.js`, `chart.js`, `explore.js`, `methodology.js`) to styles and `data/observatory/` (synced monthly from Hugging Face)
- `tools/`: observatory JSON splitter, 1,846-repo invariant sweep, and verifier scripts
- `.github/workflows/`: CI checks, monthly warehouse sync, and Cloudflare Workers deploy
- `wrangler.jsonc`: Cloudflare Workers configuration (static asset serving)

## Citation

If you use the dataset or **The Theseus Index** reports in your work, please cite:

```text
Sayyed, A. (2026) "The Theseus Index Dataset (v2026.Q4.1)". Zenodo.
Available at: https://doi.org/10.5281/zenodo.25393776.
```

## License

This project is available under the terms defined in the `LICENSE` file.
