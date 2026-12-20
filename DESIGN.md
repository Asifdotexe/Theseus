---
name: Ship of Theseus
description: Visualizing Plutarch's Ship of Theseus paradox across 1,846 open-source codebases
---

# Design System: The Ship of Theseus

## 1. Direction

- **Product:** An interactive observatory tracking how much original code survives over time across 1,846 open-source repositories.
- **Character:** `patient, exact, astronomical`
- **World:** Late-night archival study and museum placards — dark ink surfaces, `1px` hairlines, geological strata, and plain human questions.
- **Moments:**
  1. **The Paradox in Planks (`#global`):** One focal visual showing original timber vs. replaced planks over time.
  2. **The Living Strata (`#repo/<slug>`):** Geological aging ramp from ancient bronze to glacial seafoam, scrubbed at 60fps.
- **Signature:** Monospace tabular figures (`JetBrains Mono`, `tabular-nums`) paired with `Playfair Display` editorial questions and `Cmd/Ctrl+K` keycaps.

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

## 3. Surfaces & Color (Zero Slop)

- **Ink Ramp:**
  - `abyss`: `oklch(5% 0.008 260)` (canvas)
  - `surface`: `oklch(9% 0.01 260)` (cards, disclosures, chart panels)
  - `surface-raised`: `oklch(13% 0.012 260)` (active nav, popovers, hover rows)
  - `hairline`: `oklch(94% 0.004 255 / 0.08)` (`1px` structural borders)
  - `hairline-strong`: `oklch(94% 0.004 255 / 0.16)` (interactive borders)
- **Text Roles:**
  - `ice`: `oklch(94% 0.004 255)` (primary)
  - `mist`: `oklch(68% 0.014 255)` (secondary)
  - `frost`: `oklch(50% 0.014 255)` (muted / metadata)
- **Accents:**
  - `seafoam`: `oklch(72% 0.12 192)` (active selection, surviving timber)
  - `ember`: `oklch(74% 0.14 65)` (ancient strata, bulk events, AI highlights)
  - `nebula`: `oklch(60% 0.16 285)` (autonomous bot series)
- **Geological Aging Ramp (Data Strata Only):**
  - Oldest (`t = 0.0`): `oklch(58% 0.12 65)` (deep bronze)
  - Mid-era (`t = 0.5`): `oklch(62% 0.09 165)` (muted slate)
  - Newest (`t = 1.0`): `oklch(76% 0.12 195)` (glacial seafoam)
- **Forbidden CSS Primitives (Enforced in CI):**
  - `0` `backdrop-filter` blurs
  - `0` decorative `box-shadow` glows
  - `0` `linear-gradient` / `radial-gradient` card backgrounds
  - `0` `9999px` pill-soup nav wrappers

---

## 4. Typography & Spacing

- **Display (`Playfair Display`):** Large page & section questions only (`400`/`500` weight, `-0.02em` tracking). Never on labels or buttons.
- **Interface & Data (`JetBrains Mono`):** All controls, tables, labels, and figures (`400`/`500` weight, `font-variant-numeric: tabular-nums`, sentence case—no uppercase wide-tracked labels).
- **4px Grid & Nested Radii:** Spacing in multiples of `4px` (`4, 8, 12, 16, 24, 32`). Radii: `4px` keycaps/tags, `6px` inputs/buttons, `10px` cards, `12px` panels.

---

## 5. Motion & Interaction (`emil-design-eng`)

- **Never animate keyboard-initiated actions:** `Cmd/Ctrl+K` command palette opens and closes instantaneously (`0ms`).
- **Explicit transitions only:** Specify exact properties (`color`, `background-color`, `border-color`, `transform`), never `transition: all`.
- **Custom ease-out:** `cubic-bezier(0.23, 1, 0.32, 1)` (`120–200ms`). Never use `ease-in` for UI interactions.
- **Tactile press feedback:** Interactive buttons scale to `0.98` on `:active`.
- **Reduced motion:** `@media (prefers-reduced-motion: reduce)` caps all durations to `0.001ms`.
