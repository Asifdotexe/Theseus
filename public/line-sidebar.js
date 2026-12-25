/**
 * line-sidebar.js - Vanilla ES6 port of React Bits <LineSidebar />
 * Single rAF exponential-smoothing proximity curve + marker ticks + active state.
 */

const FALLOFF_CURVES = {
  linear: (p) => p,
  smooth: (p) => p * p * (3 - 2 * p),
  sharp: (p) => p * p * p,
};

export function mountLineSidebar(container, {
  items = [],
  accentColor = "#a83224",
  textColor = "#4f6270",
  markerColor = "rgba(16, 27, 38, 0.22)",
  showIndex = true,
  showMarker = true,
  proximityRadius = 100,
  maxShift = 16,
  falloff = "smooth",
  markerLength = 34,
  markerGap = 10,
  tickScale = 0.45,
  scaleTick = true,
  itemGap = 18,
  fontSize = 0.875,
  smoothing = 100,
  defaultActive = 0,
  onItemClick,
} = {}) {
  if (!container) return null;

  const nav = document.createElement("nav");
  nav.className = `line-sidebar${showMarker ? " line-sidebar--markers" : ""}${scaleTick ? " line-sidebar--scale-tick" : ""}`;
  nav.setAttribute("aria-label", "Observatory section index");
  nav.style.setProperty("--accent-color", accentColor);
  nav.style.setProperty("--text-color", textColor);
  nav.style.setProperty("--marker-color", markerColor);
  nav.style.setProperty("--marker-length", `${markerLength}px`);
  nav.style.setProperty("--marker-gap", `${markerGap}px`);
  nav.style.setProperty("--tick-scale", String(tickScale));
  nav.style.setProperty("--max-shift", `${maxShift}px`);
  nav.style.setProperty("--item-gap", `${itemGap}px`);
  nav.style.setProperty("--font-size", `${fontSize}rem`);
  nav.style.setProperty("--smoothing", `${smoothing}ms`);

  const list = document.createElement("ul");
  list.className = "line-sidebar__list";
  nav.appendChild(list);

  const itemEls = [];
  const targets = new Array(items.length).fill(0);
  const current = new Array(items.length).fill(0);
  let activeIndex = defaultActive;
  let rafId = null;
  let lastTime = 0;

  const reduced = () =>
    window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches ?? false;

  const runFrame = (now) => {
    const dt = Math.min((now - lastTime) / 1000, 0.05);
    lastTime = now;
    const tau = Math.max(smoothing, 1) / 1000;
    const k = reduced() ? 1 : 1 - Math.exp(-dt / tau);

    let moving = false;
    for (let i = 0; i < itemEls.length; i++) {
      const el = itemEls[i];
      if (!el) continue;
      const target = Math.max(targets[i] || 0, activeIndex === i ? 1 : 0);
      const cur = current[i] || 0;
      const next = cur + (target - cur) * k;
      const settled = Math.abs(target - next) < 0.0015;
      const value = settled ? target : next;
      current[i] = value;
      el.style.setProperty("--effect", value.toFixed(4));
      if (!settled) moving = true;
    }

    rafId = moving ? requestAnimationFrame(runFrame) : null;
  };

  const startLoop = () => {
    if (rafId != null) cancelAnimationFrame(rafId);
    lastTime = performance.now();
    rafId = requestAnimationFrame(runFrame);
  };

  items.forEach((item, index) => {
    const labelText = typeof item === "string" ? item : item.label;
    const li = document.createElement("li");
    li.className = "line-sidebar__item";
    li.tabIndex = 0;
    if (activeIndex === index) li.setAttribute("aria-current", "true");

    if (showMarker) {
      const marker = document.createElement("span");
      marker.className = "line-sidebar__marker";
      marker.setAttribute("aria-hidden", "true");
      li.appendChild(marker);
    }

    const label = document.createElement("span");
    label.className = "line-sidebar__label";

    if (showIndex) {
      const idx = document.createElement("span");
      idx.className = "line-sidebar__index";
      idx.textContent = String(index + 1).padStart(2, "0");
      label.appendChild(idx);
    }

    const text = document.createElement("span");
    text.className = "line-sidebar__text";
    text.textContent = labelText;
    label.appendChild(text);

    li.appendChild(label);

    const activate = () => {
      setActive(index);
      onItemClick?.(index, item);
    };

    li.addEventListener("click", activate);
    li.addEventListener("keydown", (e) => {
      if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        activate();
      }
    });

    itemEls.push(li);
    list.appendChild(li);
  });

  list.addEventListener("pointermove", (e) => {
    const rect = list.getBoundingClientRect();
    const pointerY = e.clientY - rect.top;
    const ease = FALLOFF_CURVES[falloff] ?? FALLOFF_CURVES.linear;
    for (let i = 0; i < itemEls.length; i++) {
      const el = itemEls[i];
      const center = el.offsetTop + el.offsetHeight / 2;
      const distance = Math.abs(pointerY - center);
      targets[i] = ease(Math.max(0, 1 - distance / proximityRadius));
    }
    startLoop();
  });

  list.addEventListener("pointerleave", () => {
    targets.fill(0);
    startLoop();
  });

  function setActive(index) {
    if (index === activeIndex) return;
    activeIndex = index;
    itemEls.forEach((el, i) => {
      if (i === index) el.setAttribute("aria-current", "true");
      else el.removeAttribute("aria-current");
    });
    startLoop();
  }

  container.innerHTML = "";
  container.appendChild(nav);
  startLoop();

  return {
    setActive,
    destroy() {
      if (rafId != null) cancelAnimationFrame(rafId);
      container.innerHTML = "";
    },
  };
}
