---
name: Ship of Theseus
description: Visualizing Plutarch's Ship of Theseus paradox across 1,846 open-source codebases
---

# Design System: The Ship of Theseus

## 1. Direction

- **Product:** An interactive observatory tracking how much original code survives over time across 1,846 open-source repositories.
- **Character:** `patient, exact, astronomical`
- **World:** Greek museum placard and archival monograph — warm limestone, iron-gall ink, `1px` hairlines, geological strata, and plain human questions.
- **Moments:**
  1. **The Paradox in Planks (`#global`):** One focal visual showing original timber vs. replaced planks over time.
  2. **The Living Strata (`#repo/<slug>`):** Geological aging ramp from ancient bronze to glacial seafoam, scrubbed at 60fps.
- **Signature:** Classical serif prose (`Newsreader` + `Playfair Display`), `JetBrains Mono` strictly for tabular numbers/hashes, Greek `Α · Β · Γ` chapter markers, and `Cmd/Ctrl+K` keycaps.

---

## 2. Information Architecture & Progressive Disclosure

- **Never open with a SaaS KPI-box grid.** No 4-card rows of identical bordered stat boxes.
- **Lead with the human question:** Open `#global` with Plutarch's paradox, one focal visual, and 3 unboxed typographic figures.
- **Progressive drill-downs:** Deep multi-chart breakdowns (survival by category/era/language, ecosystem migrations, bot/AI hygiene, retention by size) live inside `<details class="obs-drilldown">` disclosures that lazy-render on open.
- **Intuitive language first, schema terms in drill-downs:**
  - `How long one line lives on average` (not `Mean Code Age`)
  - `Code still here after 1 year` (not `12-Month Source Survival`)
  - `Time until half the ship is replaced` (not `Median Cohort Half-Life`)
  - `Planks replaced by bots & AI` (not `Matched Bot Commit Share`)
  - `Browse 1,846 Ships` (not `Corpus Explorer`)
  - `What We Proved` (not `Hypotheses & Methodology`)

---

## 3. Surfaces & Color (Museum Limestone & Iron-Gall Ink)

- **Limestone & Ink Ramp:**
  - `abyss` (Canvas): `#f6f1e7` (warm Attic marble / papyrus)
  - `surface` (Cards, disclosures, chart panels): `#fbf8f2`
  - `surface-raised` (Active nav, popovers, hover rows): `#ece4d5`
  - `hairline`: `rgba(26, 22, 18, 0.11)` (`1px` structural borders)
  - `hairline-strong`: `rgba(26, 22, 18, 0.24)` (interactive borders)
- **Text Roles (WCAG AA >= 4.5:1 on `#f6f1e7` / `#fbf8f2`):**
  - `ice` (Primary iron-gall ink): `#1a1612`
  - `mist` (Secondary umber): `#544a3f`
  - `frost` (Muted stone): `#665b4e`
- **Accents (Zero Green/Teal):**
  - `seafoam` (Attic Terracotta — primary signal, original timber, active highlight): `#9e3b24`
  - `ember` (Warm Sepia / Ochre — secondary series, bulk rewrites): `#7d5628`
  - `nebula` (Aegean Lapis — replaced planks, autonomous bots): `#234066`
- **Geological Aging Ramp (Attic Clay → Sepia → Aegean Lapis):**
  - Oldest (`t = 0.0`): `oklch(46% 0.14 34)` (Attic terracotta)
  - Mid-era (`t = 0.5`): `oklch(44% 0.07 65)` (aged sepia)
  - Newest (`t = 1.0`): `oklch(36% 0.09 248)` (Aegean lapis)
- **Forbidden CSS Primitives (Enforced in CI):**
  - `0` `backdrop-filter` blurs
  - `0` decorative `box-shadow` glows
  - `0` `linear-gradient` / `radial-gradient` card backgrounds
  - `0` `9999px` pill-soup nav wrappers

---

## 4. Typography & Spacing

- **Display (`Playfair Display`):** Large page & section questions only (`400`/`500` weight, `-0.02em` tracking).
- **Body Prose (`Newsreader`, fallback `Georgia, serif`):** All narrative paragraphs, descriptions, nav links, and drilldown summaries (`16px` base, `1.65` line-height).
- **Tabular Figures & Code (`JetBrains Mono`):** Strictly numbers (`tabular-nums`), axis ticks, commit SHAs, file paths, and `Cmd/Ctrl+K` keycaps.
- **4px Grid & Nested Radii:** Spacing in multiples of `4px` (`4, 8, 12, 16, 24, 32`). Radii: `4px` keycaps/tags, `6px` inputs/buttons, `10px` cards, `12px` panels.

---

## 5. Motion & Interaction (`emil-design-eng`)

- **Never animate keyboard-initiated actions:** `Cmd/Ctrl+K` command palette opens and closes instantaneously (`0ms`).
- **Explicit transitions only:** Specify exact properties (`color`, `background-color`, `border-color`, `transform`), never `transition: all`.
- **Custom ease-out:** `cubic-bezier(0.23, 1, 0.32, 1)` (`120–200ms`). Never use `ease-in` for UI interactions.
- **Tactile press feedback:** Interactive buttons scale to `0.98` on `:active`.
- **Reduced motion:** `@media (prefers-reduced-motion: reduce)` caps all durations to `0.001ms`.
