/**
 * reactbits.js - Vanilla ES6 ports of React Bits primitives:
 * BlurText, CountUp, SpotlightCard, Magnet, and AnimatedList stagger.
 */

const prefersReduced = () =>
  window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches ?? false;

/**
 * BlurText: resolves hero headings word-by-word from soft blur.
 */
export function applyBlurText(el, { stepMs = 36 } = {}) {
  if (!el || prefersReduced()) return;
  const text = (el.textContent || "").trim();
  if (!text) return;
  const words = text.split(/\s+/);
  el.textContent = "";
  words.forEach((word, i) => {
    const span = document.createElement("span");
    span.className = "rb-blur-word";
    span.style.setProperty("--rb-delay", `${Math.min(i * stepMs, 420)}ms`);
    span.textContent = word;
    el.appendChild(span);
    if (i < words.length - 1) el.appendChild(document.createTextNode(" "));
  });
}

/**
 * CountUp: smoothly counts numeric KPIs with easeOutExpo and tabular-nums.
 */
export function animateCountUp(el, target, { decimals = 1, suffix = "", duration = 700 } = {}) {
  if (!el || !Number.isFinite(target)) return;
  if (prefersReduced()) {
    el.textContent = `${target.toFixed(decimals)}${suffix}`;
    return;
  }
  const start = performance.now();
  const from = 0;
  const easeOutExpo = (t) => (t >= 1 ? 1 : 1 - Math.pow(2, -10 * t));
  const frame = (now) => {
    const p = Math.min(1, (now - start) / duration);
    const val = from + (target - from) * easeOutExpo(p);
    el.textContent = `${val.toFixed(decimals)}${suffix}`;
    if (p < 1) requestAnimationFrame(frame);
  };
  requestAnimationFrame(frame);
}

/**
 * SpotlightCard: pointer-tracking radial highlight on cards & rows.
 */
export function attachSpotlight(root, selector = ".insight-card, .chapter-row, .obs-card") {
  if (!root || prefersReduced()) return;
  root.querySelectorAll(selector).forEach((el) => {
    if (el.dataset.rbSpot) return;
    el.dataset.rbSpot = "1";
    el.classList.add("rb-spotlight");
    el.addEventListener("pointermove", (e) => {
      const rect = el.getBoundingClientRect();
      el.style.setProperty("--spot-x", `${e.clientX - rect.left}px`);
      el.style.setProperty("--spot-y", `${e.clientY - rect.top}px`);
    });
  });
}

/**
 * Magnet: subtle spring pull toward pointer on primary CTAs.
 */
export function attachMagnet(root, selector = ".chapter-nav-link.next, .submit-ship-btn") {
  if (!root || prefersReduced()) return;
  if (!window.matchMedia?.("(hover: hover) and (pointer: fine)")?.matches) return;
  root.querySelectorAll(selector).forEach((el) => {
    if (el.dataset.rbMagnet) return;
    el.dataset.rbMagnet = "1";
    el.classList.add("rb-magnet");
    el.addEventListener("pointermove", (e) => {
      const rect = el.getBoundingClientRect();
      const dx = (e.clientX - (rect.left + rect.width / 2)) * 0.18;
      const dy = (e.clientY - (rect.top + rect.height / 2)) * 0.18;
      el.style.transform = `translate3d(${dx.toFixed(1)}px, ${dy.toFixed(1)}px, 0)`;
    });
    el.addEventListener("pointerleave", () => {
      el.style.transform = "translate3d(0, 0, 0)";
    });
  });
}

/**
 * AnimatedList stagger: crisp staggered entrance for list rows.
 */
export function staggerReveal(root, selector, { stepMs = 45, maxMs = 360 } = {}) {
  if (!root || prefersReduced()) return;
  root.querySelectorAll(selector).forEach((el, i) => {
    el.classList.add("rb-stagger-item");
    el.style.setProperty("--rb-delay", `${Math.min(i * stepMs, maxMs)}ms`);
  });
}

/**
 * AnimatedContent: GSAP + ScrollTrigger port of React Bits <AnimatedContent />.
 * Reveals sections/children on scroll with slide, optional blur/scale, and stagger.
 */
export function animateContent(
  el,
  {
    distance = 56,
    direction = "vertical",
    reverse = false,
    duration = 0.75,
    ease = "power3.out",
    initialOpacity = 0,
    animateOpacity = true,
    scale = 1,
    blur = 0,
    threshold = 0.1,
    delay = 0,
    stagger = 0,
    once = true,
  } = {}
) {
  if (!el || prefersReduced()) return;
  const gsap = window.gsap;
  const ScrollTrigger = window.ScrollTrigger;
  if (gsap && ScrollTrigger) {
    gsap.registerPlugin(ScrollTrigger);
    const targets = stagger > 0 && el.children.length ? Array.from(el.children) : [el];
    const axis = direction === "horizontal" ? "x" : "y";
    const sign = reverse ? -1 : 1;
    const from = {
      [axis]: distance * sign,
      scale,
      opacity: animateOpacity ? initialOpacity : 1,
    };
    const to = {
      [axis]: 0,
      scale: 1,
      opacity: 1,
      duration,
      ease,
      delay: Math.max(delay, 0),
      clearProps: "transform,filter",
    };
    if (blur > 0) {
      from.filter = `blur(${blur}px)`;
      to.filter = "blur(0px)";
    }
    if (stagger > 0) to.stagger = { each: stagger, from: "start" };

    gsap.set(targets, from);
    ScrollTrigger.create({
      trigger: el,
      start: `top ${(1 - threshold) * 100}%`,
      once,
      onEnter: () => gsap.to(targets, to),
    });
    return;
  }

  // Fallback when GSAP is unavailable
  el.style.opacity = animateOpacity ? String(initialOpacity) : "1";
  el.style.transform = direction === "horizontal"
    ? `translate3d(${(reverse ? -1 : 1) * distance}px, 0, 0)`
    : `translate3d(0, ${(reverse ? -1 : 1) * distance}px, 0)`;
  el.style.transition = `opacity ${duration}s cubic-bezier(0.22, 1, 0.36, 1), transform ${duration}s cubic-bezier(0.22, 1, 0.36, 1)`;
  const io = new IntersectionObserver(
    (entries) => {
      if (entries.some((e) => e.isIntersecting)) {
        el.style.opacity = "1";
        el.style.transform = "translate3d(0, 0, 0)";
        if (once) io.disconnect();
      }
    },
    { threshold: Math.min(0.25, threshold) }
  );
  io.observe(el);
}
