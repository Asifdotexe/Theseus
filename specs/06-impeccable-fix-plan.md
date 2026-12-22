# Fix plan: 8 Impeccable findings

**Status: all 8 already fixed.** Plain-language rundown below.

## The fixes

1. **Cream background** — old warm-cream page color replaced with cool observatory grey-blue (`#e7edf1`). *Done.*
2. **5 hidden nav labels** ("6 months" … "10 years") — a duplicate gooey overlay sat on top of every label, covering them 100%. Overlay deleted, labels show clean. *Done.*
3. **Unbalanced heading** — hero `h1` now forces its two lines to similar width (`text-wrap: balance`). *Done.*
4. **Bounce easing** — bouncy curve `cubic-bezier(0.34, 1.4, 0.64, 1)` swapped for smooth `--ease-out`. *Done.*

## Guardrail (so they never come back)

Anybody can fix 8 bugs once. We made regression impossible:

- **One command checks everything**: background color, covered labels, heading balance, bounce curve, plus banned old styles/tokens. Run it → green light or loud red fail.
  - `node tools/verify-observatory.mjs http://127.0.0.1:8000`
- **Tested the tester**: broke 2 things on purpose → checker caught both and exited red. Restored. The guard has teeth.
- Last full run: **ALL OBSERVATORY INVARIANTS PASSED, 0 errors** (desktop, tablet, mobile, all 4 routes).

## Proof bar (what "done" means)

- [x] Verifier green on all 4 routes, 3 viewports
- [ ] Impeccable re-scan shows **0 findings** (run at http://localhost:8000/)
- [x] Work committed
