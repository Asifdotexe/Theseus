/**
 * dock.js - Vanilla ES6 port of React Bits <Dock /> (spring magnification, hop, labels, context menu).
 */

const EDGE = 12;
const HOP = 0.4;
const HOP_TIME = 0.38;
const HOLD_TIME = 450;
const TAIL = 9;
const TAIL_HALF = 9;
const MENU_RADIUS = 10;
const MENU_GAP = 8;
const MARGIN = 8;
const POP = "cubic-bezier(0.2, 1.25, 0.4, 1)";

const LIGHT_TOKENS = {
  "--dock-panel": "rgba(248, 250, 251, 0.86)",
  "--dock-panel-edge": "rgba(16, 27, 38, 0.12)",
  "--dock-panel-highlight": "rgba(255, 255, 255, 0.95)",
  "--dock-panel-shadow": "0 22px 44px -22px rgba(16, 27, 38, 0.28), 0 6px 16px -10px rgba(16, 27, 38, 0.16)",
  "--dock-tile": "linear-gradient(180deg, #ffffff 0%, #eef3f6 100%)",
  "--dock-tile-edge": "rgba(16, 27, 38, 0.1)",
  "--dock-tile-highlight": "rgba(255, 255, 255, 1)",
  "--dock-tile-shadow": "0 4px 10px -5px rgba(16, 27, 38, 0.24)",
  "--dock-ink": "#101b26",
  "--dock-label": "#ffffff",
  "--dock-label-ink": "#101b26",
  "--dock-separator": "rgba(16, 27, 38, 0.14)",
  "--dock-press": "brightness(0.92)",
  "--dock-menu": "rgba(248, 250, 251, 0.92)",
  "--dock-menu-edge": "rgba(16, 27, 38, 0.14)",
  "--dock-menu-ink": "#101b26",
  "--dock-menu-separator": "rgba(16, 27, 38, 0.1)",
  "--dock-menu-shadow": "0 18px 40px -14px rgba(16, 27, 38, 0.28), 0 3px 10px rgba(16, 27, 38, 0.1)",
  "--dock-accent": "#1f4a78",
};

const clamp = (v, min, max) => Math.min(Math.max(v, min), Math.max(min, max));

function menuPath(width, height, at) {
  const r = MENU_RADIUS;
  const p = (x, y) => `${(x + TAIL).toFixed(2)} ${(y + TAIL).toFixed(2)}`;
  const q = (u, v) => p(at - u, height + v);
  const tail = `L ${q(-TAIL_HALF, 0)} L ${q(-TAIL_HALF * 0.18, TAIL * 0.82)} Q ${q(0, TAIL)} ${q(TAIL_HALF * 0.18, TAIL * 0.82)} L ${q(TAIL_HALF, 0)}`;
  return [
    `M ${p(r, 0)}`,
    `L ${p(width - r, 0)} A ${r} ${r} 0 0 1 ${p(width, r)}`,
    `L ${p(width, height - r)} A ${r} ${r} 0 0 1 ${p(width - r, height)}`,
    tail,
    `L ${p(r, height)} A ${r} ${r} 0 0 1 ${p(0, height - r)}`,
    `L ${p(0, r)} A ${r} ${r} 0 0 1 ${p(r, 0)} Z`,
  ].join(" ");
}

export function mountDock(container, {
  items = [],
  baseItemSize = 46,
  magnification = 64,
  distance = 170,
  panelHeight = 62,
  gap = 8,
  roundness = 0.5,
  spring = { mass: 0.1, stiffness: 150, damping: 12 },
  bounce = true,
} = {}) {
  if (!container) return null;
  const reduce = window.matchMedia?.("(prefers-reduced-motion: reduce)").matches ?? false;
  const rawBase = Math.max(16, baseItemSize);
  const rawPeak = Math.max(rawBase, magnification);
  const rawThickness = Math.max(rawBase, panelHeight);
  const rawGap = Math.max(0, gap);
  const totalLen =
    items.reduce((sum, it) => sum + (it?.separator ? 1 : rawBase), 0) +
    rawGap * Math.max(0, items.length - 1) +
    rawThickness - rawBase +
    (rawPeak - rawBase);

  const root = document.createElement("nav");
  root.className = "dock dock--bottom";
  root.setAttribute("role", "toolbar");
  root.setAttribute("aria-label", "Observatory Dock");
  Object.entries(LIGHT_TOKENS).forEach(([k, v]) => root.style.setProperty(k, v));
  root.style.setProperty("--dock-round", String(clamp(roundness, 0, 1)));

  let fit = 1;
  let base = rawBase;
  let peak = rawPeak;
  let thickness = rawThickness;
  let dist = Math.max(1, distance);
  let scaledGap = rawGap;

  const applyScale = () => {
    const room = document.documentElement.clientWidth - EDGE * 2;
    fit = totalLen > 0 ? Math.min(1, Math.max(0.55, room / totalLen)) : 1;
    base = rawBase * fit;
    peak = rawPeak * fit;
    thickness = rawThickness * fit;
    dist = Math.max(1, distance) * fit;
    scaledGap = rawGap * fit;
    root.style.setProperty("--dock-base", `${base}px`);
    root.style.setProperty("--dock-thickness", `${thickness}px`);
    root.style.setProperty("--dock-gap", `${scaledGap}px`);
    root.style.setProperty("--dock-pad", `${(thickness - base) / 2}px`);
    root.style.setProperty("--dock-reach", `${peak - base}px`);
  };

  const itemEls = [];
  items.forEach((item, index) => {
    if (item?.separator) {
      const sep = document.createElement("span");
      sep.className = "dock-separator";
      sep.setAttribute("aria-hidden", "true");
      root.appendChild(sep);
      itemEls.push(null);
      return;
    }
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "dock-item";
    btn.setAttribute("aria-label", item.label || "");
    if (item.route) btn.dataset.route = item.route;
    if (item.active) btn.dataset.active = "true";
    if (item.menu?.length) btn.setAttribute("aria-haspopup", "menu");

    btn.innerHTML = `
      <span class="dock-tile">
        <span class="dock-face">${item.icon || ""}</span>
      </span>
      <span class="dock-dot" aria-hidden="true"></span>
      <span class="dock-label" aria-hidden="true">${item.label || ""}</span>
    `;
    root.appendChild(btn);
    itemEls.push(btn);
  });

  container.replaceChildren(root);
  applyScale();

  const ro = new ResizeObserver(() => { applyScale(); wake(); });
  ro.observe(document.documentElement);

  const motion = new Map();
  const pointer = { x: 0, inside: false };
  let focused = -1;
  let held = null;
  let lastFocus = null;
  let lastRest = [];
  let lastBase = base;
  let raf = 0;
  let last = 0;

  const entry = (idx) => {
    let st = motion.get(idx);
    if (!st) {
      st = { size: base, velocity: 0, lift: 0, rise: 0, launch: 0, gravity: 0, hopping: false, drawn: "" };
      motion.set(idx, st);
    }
    return st;
  };

  const tick = (now) => {
    raf = 0;
    const dt = Math.min(1 / 30, Math.max(0.001, (now - last) / 1000));
    last = now;
    if (base !== lastBase) {
      const ratio = base / lastBase;
      motion.forEach((st) => { st.size *= ratio; st.velocity *= ratio; });
      lastBase = base;
    }
    const rect = root.getBoundingClientRect();
    const center = rect.left + rect.width / 2;
    const spans = items.map((it) => (it?.separator ? 1 : base));
    let cursor = -(spans.reduce((s, n) => s + n, 0) + scaledGap * Math.max(0, spans.length - 1)) / 2;
    const rest = spans.map((sp) => {
      const mid = cursor + sp / 2;
      cursor += sp + scaledGap;
      return mid;
    });
    const focus = held !== null ? held : pointer.inside ? pointer.x - center : rest[focused] ?? null;
    lastFocus = focus;
    lastRest = rest;

    const steps = Math.max(1, Math.ceil(dt * 240));
    const h = dt / steps;
    const k = (spring.stiffness ?? 150) / (spring.mass ?? 0.1);
    const c = (spring.damping ?? 12) / (spring.mass ?? 0.1);
    let moving = false;

    items.forEach((it, idx) => {
      const node = itemEls[idx];
      if (!node || it?.separator) return;
      const st = entry(idx);
      const reach = focus === null ? 1 : Math.abs(focus - rest[idx]) / dist;
      const target = base + (peak - base) * (reach < 1 ? Math.cos((reach * Math.PI) / 2) ** 2 : 0);
      if (reduce) {
        st.size = target;
        st.velocity = 0;
      } else {
        for (let i = 0; i < steps; i++) {
          st.velocity = (st.velocity + h * k * (target - st.size)) / (1 + h * c + h * h * k);
          st.size += st.velocity * h;
          if (!st.hopping) continue;
          st.rise -= st.gravity * h;
          st.lift += st.rise * h;
          if (st.lift <= 0) {
            st.lift = 0;
            st.rise *= -0.36;
            if (st.rise < st.launch * 0.2) {
              st.rise = 0;
              st.hopping = false;
              node.removeAttribute("data-hop");
            }
          }
        }
      }
      if (Math.abs(st.velocity) < 0.01 && Math.abs(target - st.size) < 0.01) {
        st.size = target;
        st.velocity = 0;
      } else {
        moving = true;
      }
      if (st.hopping) moving = true;
      const size = Math.max(1, st.size);
      const drawn = `${size.toFixed(2)} ${st.lift.toFixed(2)}`;
      if (drawn === st.drawn) return;
      st.drawn = drawn;
      node.style.width = `${size}px`;
      node.style.height = `${size}px`;
      const tile = node.firstElementChild;
      if (tile) tile.style.transform = `translate(0, ${-st.lift}px) scale(${size / base})`;
    });
    if (moving) raf = requestAnimationFrame(tick);
  };

  const wake = () => {
    if (raf) return;
    last = performance.now();
    raf = requestAnimationFrame(tick);
  };

  const hop = (idx) => {
    const node = itemEls[idx];
    if (reduce || !bounce || !node) return;
    const st = entry(idx);
    if (st.hopping) return;
    const height = st.size * HOP;
    st.gravity = (8 * height) / (HOP_TIME * HOP_TIME);
    st.launch = (st.gravity * HOP_TIME) / 2;
    st.rise = st.launch;
    st.hopping = true;
    node.setAttribute("data-hop", "");
    wake();
  };

  // Context menu for items with `.menu`
  let activeMenuEl = null;
  let activeMenuIdx = -1;
  let pressTimer = 0;

  const closeMenu = (restoreFocus = false) => {
    if (!activeMenuEl) return;
    const el = activeMenuEl;
    const idx = activeMenuIdx;
    activeMenuEl = null;
    activeMenuIdx = -1;
    held = null;
    itemEls[idx]?.removeAttribute("data-open");
    el.remove();
    wake();
    if (restoreFocus) itemEls[idx]?.focus({ preventScroll: true });
  };

  const openMenu = (idx, focusFirst = false) => {
    const rows = items[idx]?.menu;
    const node = itemEls[idx];
    if (!rows?.length || !node) return false;
    if (activeMenuIdx === idx) return true;
    closeMenu(false);
    held = lastFocus ?? lastRest[idx] ?? 0;
    activeMenuIdx = idx;
    node.setAttribute("data-open", "");
    wake();

    const rect = node.getBoundingClientRect();
    const x = rect.left + rect.width / 2;
    const y = rect.top - MENU_GAP;
    const outer = document.createElement("div");
    outer.className = "dock-menu";
    outer.setAttribute("data-dock-menu", "");
    Object.entries(LIGHT_TOKENS).forEach(([k, v]) => outer.style.setProperty(k, v));
    outer.innerHTML = `
      <span class="dock-menu-shadow"></span>
      <span class="dock-menu-glass"></span>
      <svg class="dock-menu-shape" aria-hidden="true"><path></path></svg>
      <div class="dock-menu-list" role="menu" aria-label="${items[idx].label}" tabindex="-1">
        <span class="dock-menu-highlight"></span>
      </div>
    `;
    const list = outer.querySelector(".dock-menu-list");
    const hl = outer.querySelector(".dock-menu-highlight");
    const rowBtns = [];
    rows.forEach((r, rIdx) => {
      if (r.separator) {
        const sep = document.createElement("span");
        sep.className = "dock-menu-separator";
        sep.setAttribute("role", "separator");
        list.appendChild(sep);
        rowBtns.push(null);
        return;
      }
      const b = document.createElement("button");
      b.type = "button";
      b.className = "dock-menu-row";
      b.setAttribute("role", "menuitem");
      b.tabIndex = -1;
      b.innerHTML = `<span class="dock-menu-text">${r.label}</span>`;
      b.addEventListener("pointerenter", () => {
        rowBtns.forEach((el) => el?.removeAttribute("data-active"));
        b.setAttribute("data-active", "");
        hl.style.transform = `translateY(${b.offsetTop}px)`;
        hl.style.height = `${b.offsetHeight}px`;
        hl.style.opacity = "1";
      });
      b.addEventListener("click", () => {
        closeMenu(false);
        r.onClick?.();
      });
      list.appendChild(b);
      rowBtns.push(b);
    });
    document.body.appendChild(outer);

    const w = list.offsetWidth;
    const h = list.offsetHeight;
    const vw = document.documentElement.clientWidth;
    const left = clamp(x - w / 2, MARGIN, vw - MARGIN - w);
    const top = y - TAIL - h;
    const at = clamp(x - left, MENU_RADIUS + TAIL_HALF, w - MENU_RADIUS - TAIL_HALF);
    const path = menuPath(w, h, at);
    outer.style.left = `${left}px`;
    outer.style.top = `${top}px`;
    outer.style.transformOrigin = `${at}px ${h + TAIL}px`;
    outer.style.visibility = "visible";
    outer.querySelector(".dock-menu-glass").style.clipPath = `path('${path}')`;
    outer.querySelector("path").setAttribute("d", path);
    if (!reduce) {
      outer.animate([{ transform: "scale(0.86)", opacity: 0 }, { transform: "scale(1)", opacity: 1 }], { duration: 240, easing: POP });
    }
    list.addEventListener("keydown", (e) => {
      if (e.key === "Escape" || e.key === "Tab") { e.preventDefault(); closeMenu(true); }
    });
    if (focusFirst && rowBtns[0]) rowBtns[0].focus({ preventScroll: true });
    else list.focus({ preventScroll: true });
    activeMenuEl = outer;
    return true;
  };

  document.addEventListener("pointerdown", (e) => {
    if (!activeMenuEl) return;
    if (e.target instanceof Element && (e.target.closest("[data-dock-menu]") || itemEls[activeMenuIdx]?.contains(e.target))) return;
    closeMenu(false);
  }, true);

  root.addEventListener("pointermove", (e) => { pointer.x = e.clientX; pointer.inside = true; wake(); });
  root.addEventListener("pointerleave", () => { pointer.inside = false; wake(); });

  items.forEach((item, idx) => {
    const btn = itemEls[idx];
    if (!btn) return;
    btn.addEventListener("pointerdown", (e) => {
      if (item.menu?.length && e.button === 0) {
        window.clearTimeout(pressTimer);
        pressTimer = window.setTimeout(() => openMenu(idx, false), HOLD_TIME);
      }
    });
    btn.addEventListener("pointerup", () => window.clearTimeout(pressTimer));
    btn.addEventListener("contextmenu", (e) => {
      if (!item.menu?.length) return;
      e.preventDefault();
      window.clearTimeout(pressTimer);
      openMenu(idx, false);
    });
    btn.addEventListener("click", () => {
      window.clearTimeout(pressTimer);
      if (activeMenuIdx === idx) { closeMenu(false); return; }
      hop(idx);
      item.onClick?.();
    });
    btn.addEventListener("focus", () => { if (btn.matches(":focus-visible")) { focused = idx; wake(); } });
    btn.addEventListener("blur", () => { focused = -1; wake(); });
    btn.addEventListener("keydown", (e) => {
      if (e.key === "ArrowUp" && openMenu(idx, true)) { e.preventDefault(); return; }
      const order = items.flatMap((it, i) => (it?.separator ? [] : [i]));
      const at = order.indexOf(idx);
      if (e.key === "ArrowLeft") { e.preventDefault(); itemEls[order[(at - 1 + order.length) % order.length]]?.focus(); }
      else if (e.key === "ArrowRight") { e.preventDefault(); itemEls[order[(at + 1) % order.length]]?.focus(); }
      else if (e.key === "Home") { e.preventDefault(); itemEls[order[0]]?.focus(); }
      else if (e.key === "End") { e.preventDefault(); itemEls[order[order.length - 1]]?.focus(); }
    });
  });

  wake();

  return {
    setActiveRoute(route) {
      itemEls.forEach((btn) => {
        if (!btn) return;
        btn.dataset.active = btn.dataset.route === route ? "true" : "false";
      });
    },
  };
}
