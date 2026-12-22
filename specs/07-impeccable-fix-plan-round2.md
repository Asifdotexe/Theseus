# Fix plan: round 2 — Impeccable re-scan (11 findings)

**Status: all 11 fixed.** Plain-language rundown below.

## The findings and the fixes

1. **Nested card** — `.source-stack__page` sat inside `.source-stack__panel` as a second framed box (own background + border). Removed the inner frame; the page now fills its panel with only a subtle radius and gap (`public/style.css:1068`). One frame, no card-in-card.
2. **Ten undersized text findings (10px)** — the offender was d3's axis generator. `axis()` stamps presentation attributes `font-size="10"` directly on axis `<text>` elements, so empty/unstyled tick labels inherited 10px no matter what the stylesheet said. Fixed at the root with one CSS override, `svg [font-size="10"] { font-size: 12px; }` (`public/style.css:412`).
3. **Small UI labels** bumped to the floors (body/chart ≥12px, functional UI ≥11px):
   - CSS: `.obs-chart-legend` 0.75rem, `.obs-callout` 0.75rem, `.source-stack__meta` 0.7rem, `.cmdk-kbd`/`.cmdk-esc` 0.7rem, `.help-icon` 0.7rem, `.dep-stat-label` 0.7rem, `.gooey-nav__link` mobile 0.7rem.
   - JS chart labels (global/chart/methodology/explore): all hard-coded font sizes raised to 12px.

`public/style.css` ends at **1079 lines** (cap 1100). No new dependencies.

## Guardrail (so they never come back)

The round-1 verifier (`tools/verify-observatory.mjs`) grew four permanent checks:

- **Static CSS font floor**: no rule in `public/style.css` below 11px.
- **Static JS chart floor**: no font-size below 12px in the chart files.
- **Static nested-card rule**: `.source-stack__page` must not set `background` or `border`.
- **Runtime text floor** (desktop × all 4 routes): every direct text node ≥11px; legend items and callouts ≥12px; every `svg text` ≥12px; `.source-stack__page` renders with transparent background and zero border width.

**Tested the tester** — three separate negative tests, each caught with the exact expected message and exit code 1, then reverted:

| Sabotage | Verifier said |
|---|---|
| `.obs-legend-item` → 0.6875rem | `body:.obs-legend-item = 11px` |
| `.source-stack__page` background + border restored | `must not set background (nested card)` |
| `svg [font-size="10"]` override deleted | `svg text "" = 10px` |

**Screenshot audit** — all 8 viewport × route captures eyeballed: 12px axis labels legible, no collisions, no regressions. Route↔filename binding verified programmatically (nav-active text read at capture time matches the route for every shot).

## Proof bar (what "done" means)

- [x] Verifier green: `ALL OBSERVATORY INVARIANTS PASSED`, exit 0 (3 viewports × 4 routes, contrast, overflow, console/HTTP/SVG errors, all named assertions)
- [x] All 3 negative tests fail loudly and were reverted
- [x] All 8 screenshots eyeballed clean
- [ ] Impeccable re-scan shows **0 findings** (run at http://localhost:8000/)
- [x] Work committed
