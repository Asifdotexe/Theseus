/**
 * swipe-toast.js - Vanilla ES6 port of React Bits <SwipeToast />
 * Drag-to-dismiss swipe physics, rubberband resistance, keyboard Escape, and optional fuse.
 */

const FLICK = 0.11;
const DEAD_ZONE = 3;
const RESIST_PX = 24;

const rubberband = (over, dim, c = 0.55) => (over * dim * c) / (dim + c * Math.abs(over));

const velocityOf = (hist) => {
  if (hist.length < 2) return 0;
  const [t0, y0] = hist[0];
  const [t1, y1] = hist[hist.length - 1];
  return performance.now() - t1 > 100 ? 0 : (y1 - y0) / Math.max(1, t1 - t0);
};

export function mountSwipeToast(
  container,
  {
    title = "",
    description = "",
    icon = "",
    actionLabel = "Got it",
    onAction,
    onClose,
    background = "#f8fafb",
    color = "#101b26",
    fuseColor = "#a83224",
    width = 356,
    radius = 12,
    slideMs = 360,
    swipeDistance = 40,
    duration = 0,
    placement = "above-dock",
    mobileOnly = true,
  } = {}
) {
  if (!container) return null;

  const root = document.createElement("div");
  root.className = `swipe-toast${mobileOnly ? " swipe-toast--mobile-only" : ""}`;
  root.dataset.phase = "open";
  root.dataset.placement = placement;
  root.dataset.fuse = duration > 0 ? "bottom" : "none";
  root.dataset.mounted = "true";
  root.style.setProperty("--st-bg", background);
  root.style.setProperty("--st-ink", color);
  root.style.setProperty("--st-fuse", fuseColor);
  root.style.setProperty("--st-w", `${width}px`);
  root.style.setProperty("--st-radius", `${radius}px`);
  root.style.setProperty("--st-slide", `${slideMs}ms`);

  const gate = document.createElement("div");
  gate.className = "swipe-toast__gate";
  const lift = document.createElement("div");
  lift.className = "swipe-toast__lift";

  const card = document.createElement("div");
  card.className = "swipe-toast__card";
  card.setAttribute("role", "status");
  card.setAttribute("aria-live", "polite");
  card.setAttribute("aria-atomic", "true");
  card.tabIndex = 0;

  if (icon) {
    const iconSpan = document.createElement("span");
    iconSpan.className = "swipe-toast__icon";
    iconSpan.setAttribute("aria-hidden", "true");
    iconSpan.innerHTML = icon;
    card.appendChild(iconSpan);
  }

  const body = document.createElement("span");
  body.className = "swipe-toast__body";
  const titleEl = document.createElement("span");
  titleEl.className = "swipe-toast__title";
  titleEl.textContent = title;
  body.appendChild(titleEl);
  if (description) {
    const descEl = document.createElement("span");
    descEl.className = "swipe-toast__desc";
    descEl.textContent = description;
    body.appendChild(descEl);
  }
  card.appendChild(body);

  let closed = false;
  let fuseAnim = null;
  let drag = null;
  let currentY = 0;

  const finish = (reason) => {
    root.dataset.phase = "gone";
    onClose?.(reason);
  };

  const close = (reason = "close", { immediate = false } = {}) => {
    if (closed) return;
    closed = true;
    fuseAnim?.pause();
    if (immediate) {
      finish(reason);
      return;
    }
    root.dataset.phase = "closing";
    setTimeout(() => finish(reason), Math.round(slideMs * 0.7) + 40);
  };

  if (actionLabel) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "swipe-toast__action";
    btn.textContent = actionLabel;
    btn.addEventListener("click", () => {
      onAction?.();
      close("action");
    });
    card.appendChild(btn);
  }

  const fuse = document.createElement("i");
  fuse.className = "swipe-toast__fuse";
  fuse.setAttribute("aria-hidden", "true");
  card.appendChild(fuse);

  card.addEventListener("pointerdown", (e) => {
    if (e.button !== 0 || closed || e.target.closest("button")) return;
    try {
      card.setPointerCapture(e.pointerId);
    } catch (_) {}
    fuseAnim?.pause();
    drag = { id: e.pointerId, startY: e.clientY, grab: null, moved: false, hist: [[performance.now(), currentY]] };
  });

  card.addEventListener("pointermove", (e) => {
    if (!drag || drag.id !== e.pointerId) return;
    if (drag.grab === null) {
      if (Math.abs(e.clientY - drag.startY) < DEAD_ZONE) return;
      drag.grab = e.clientY - currentY;
      card.dataset.swiping = "";
    }
    const raw = e.clientY - drag.grab;
    currentY = raw >= 0 ? raw : rubberband(raw, RESIST_PX);
    card.style.transition = "none";
    card.style.transform = `translateY(${currentY.toFixed(1)}px)`;
    card.style.opacity = String(Math.max(0.2, 1 - Math.max(0, currentY) / 140));
    drag.moved = true;
    drag.hist.push([performance.now(), currentY]);
    if (drag.hist.length > 4) drag.hist.shift();
  });

  const endDrag = (e) => {
    if (!drag || drag.id !== e.pointerId) return;
    const d = drag;
    drag = null;
    delete card.dataset.swiping;
    try {
      card.releasePointerCapture(e.pointerId);
    } catch (_) {}
    const v = velocityOf(d.hist);
    if (e.type === "pointerup" && currentY > 0 && (v > FLICK || (currentY >= swipeDistance && v >= 0))) {
      card.style.transition = "transform 220ms cubic-bezier(0.23, 1, 0.32, 1), opacity 180ms ease";
      card.style.transform = `translateY(${Math.round(currentY + card.offsetHeight)}px)`;
      card.style.opacity = "0";
      closed = true;
      setTimeout(() => finish("swipe"), 200);
      return;
    }
    currentY = 0;
    card.style.transition = "transform 360ms cubic-bezier(0.23, 1, 0.32, 1), opacity 220ms ease";
    card.style.transform = "translateY(0)";
    card.style.opacity = "1";
    if (fuseAnim?.playState === "paused") fuseAnim.play();
  };

  card.addEventListener("pointerup", endDrag);
  card.addEventListener("pointercancel", endDrag);
  card.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      e.stopPropagation();
      close("escape", { immediate: true });
    }
  });

  lift.appendChild(card);
  gate.appendChild(lift);
  root.appendChild(gate);
  container.innerHTML = "";
  container.appendChild(root);

  requestAnimationFrame(() => {
    root.dataset.mounted = "true";
  });

  if (duration > 0 && typeof fuse.animate === "function") {
    fuseAnim = fuse.animate([{ transform: "scaleX(1)" }, { transform: "scaleX(0)" }], {
      duration,
      easing: "linear",
      fill: "forwards",
    });
    fuseAnim.onfinish = () => close("timeout");
  }

  return {
    close,
    destroy() {
      fuseAnim?.cancel();
      container.innerHTML = "";
    },
  };
}
