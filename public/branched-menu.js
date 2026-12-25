/**
 * branched-menu.js - Vanilla ES6 port of React Bits <BranchedMenu />
 * Timeline-styled collapsible section tree with curved SVG trunk/branches,
 * animated stroke-dashoffset accent travel, and auto-expand on scroll.
 */

const SVG_NS = "http://www.w3.org/2000/svg";
const PAD = 4;
const MARK = 16;

function chevronSvg() {
  return `<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m6 9 6 6 6-6"/></svg>`;
}

export function mountBranchedMenu(
  container,
  {
    items = [],
    defaultOpen = [0],
    defaultActive = "",
    onSelect,
    onSectionClick,
    color = "#101b26",
    accentColor = "#a83224",
    lineColor = "#cfd9e0",
    width = 248,
    rowHeight = 32,
    indent = 34,
    trunk = 12,
    radius = 9,
    lineWidth = 1.5,
    fontSize = 13.5,
    drawDuration = 380,
    foldDuration = 280,
  } = {}
) {
  if (!container) return null;

  const openSet = new Set(Array.isArray(defaultOpen) ? defaultOpen : defaultOpen >= 0 ? [defaultOpen] : []);
  let activeValue = defaultActive || (items[defaultOpen?.[0] ?? 0]?.children?.[0]?.value ?? items[0]?.value ?? "");

  const nav = document.createElement("nav");
  nav.className = "branched-menu";
  nav.setAttribute("aria-label", "Observatory timeline index");
  nav.style.setProperty("--bm-w", `${width}px`);
  nav.style.setProperty("--bm-ink", color);
  nav.style.setProperty("--bm-accent", accentColor);
  nav.style.setProperty("--bm-line", lineColor);
  nav.style.setProperty("--bm-font", `${fontSize}px`);
  nav.style.setProperty("--bm-row", `${rowHeight}px`);
  nav.style.setProperty("--bm-indent", `${indent}px`);
  nav.style.setProperty("--bm-line-w", String(lineWidth));
  nav.style.setProperty("--bm-draw", `${drawDuration}ms`);
  nav.style.setProperty("--bm-fold", `${foldDuration}ms`);

  const marker = document.createElement("span");
  marker.className = "branched-menu__marker";
  marker.setAttribute("aria-hidden", "true");
  nav.appendChild(marker);

  const r = Math.max(0, Math.min(radius, rowHeight / 2 - 2, indent - trunk - 6));
  const endX = Math.max(trunk, indent - 6);
  const rowY = (k) => PAD + k * rowHeight + rowHeight / 2;
  const branchPath = (k) => `M ${trunk} ${rowY(k) - r} A ${r} ${r} 0 0 0 ${trunk + r} ${rowY(k)} H ${endX}`;
  const reachPath = (k) => `M ${trunk} 0 V ${rowY(k) - r} A ${r} ${r} 0 0 0 ${trunk + r} ${rowY(k)} H ${endX}`;
  const pathLength = (k) => rowY(k) - r + (Math.PI * r) / 2 + (endX - trunk - r);

  const sectionEls = [];
  const headBtns = [];
  const childEntries = []; // { sectionIndex, value, btn, reachEl, len }

  items.forEach((item, i) => {
    const kids = item.children || null;
    const isOpen = kids ? openSet.has(i) : false;

    const sectionEl = document.createElement("div");
    sectionEl.className = "branched-menu__section";
    if (isOpen) sectionEl.setAttribute("data-open", "");

    const headBtn = document.createElement("button");
    headBtn.type = "button";
    headBtn.className = "branched-menu__head";
    if (kids) headBtn.setAttribute("aria-expanded", String(isOpen));

    const headLabel = document.createElement("span");
    headLabel.className = "branched-menu__head-label";
    const idxSpan = document.createElement("span");
    idxSpan.className = "branched-menu__index";
    idxSpan.textContent = String(i + 1).padStart(2, "0");
    const txtSpan = document.createElement("span");
    txtSpan.textContent = item.label;
    headLabel.appendChild(idxSpan);
    headLabel.appendChild(txtSpan);
    headBtn.appendChild(headLabel);

    if (kids) {
      const chev = document.createElement("span");
      chev.className = "branched-menu__chevron";
      chev.setAttribute("aria-hidden", "true");
      chev.innerHTML = chevronSvg();
      headBtn.appendChild(chev);
    }

    headBtn.addEventListener("click", () => {
      if (kids) {
        const willOpen = !openSet.has(i);
        if (willOpen) openSet.add(i);
        else openSet.delete(i);
        syncDom();
        onSectionClick?.(i, item, willOpen);
      } else {
        setActive(item.value ?? item.label, { autoExpand: false });
        onSelect?.(item.value ?? item.label, item);
      }
    });

    sectionEl.appendChild(headBtn);
    headBtns.push(headBtn);

    if (kids) {
      const body = document.createElement("div");
      body.className = "branched-menu__body";
      const fold = document.createElement("div");
      fold.className = "branched-menu__fold";
      const tree = document.createElement("div");
      tree.className = "branched-menu__tree";
      const bodyH = PAD * 2 + kids.length * rowHeight;
      tree.style.height = `${bodyH}px`;
      tree.setAttribute("aria-hidden", String(!isOpen));

      const svg = document.createElementNS(SVG_NS, "svg");
      svg.setAttribute("class", "branched-menu__lines");
      svg.setAttribute("width", String(indent));
      svg.setAttribute("height", String(bodyH));
      svg.setAttribute("aria-hidden", "true");

      const trunkEl = document.createElementNS(SVG_NS, "path");
      trunkEl.setAttribute("class", "branched-menu__base");
      trunkEl.setAttribute("d", `M ${trunk} 0 V ${rowY(kids.length - 1) - r}`);
      svg.appendChild(trunkEl);

      kids.forEach((kid, k) => {
        const base = document.createElementNS(SVG_NS, "path");
        base.setAttribute("class", "branched-menu__base");
        base.setAttribute("d", branchPath(k));
        svg.appendChild(base);
      });

      const reachEls = kids.map((kid, k) => {
        const reach = document.createElementNS(SVG_NS, "path");
        const len = pathLength(k);
        reach.setAttribute("class", "branched-menu__reach");
        reach.setAttribute("d", reachPath(k));
        reach.style.strokeDasharray = String(len);
        reach.style.strokeDashoffset = kid.value === activeValue ? "0" : String(len);
        svg.appendChild(reach);
        return { reach, len };
      });

      tree.appendChild(svg);

      kids.forEach((kid, k) => {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "branched-menu__item";
        btn.tabIndex = isOpen ? 0 : -1;
        const lbl = document.createElement("span");
        lbl.className = "branched-menu__label";
        lbl.textContent = kid.label;
        btn.appendChild(lbl);

        btn.addEventListener("click", () => {
          setActive(kid.value, { autoExpand: true });
          onSelect?.(kid.value, kid);
        });

        tree.appendChild(btn);
        childEntries.push({
          sectionIndex: i,
          value: kid.value,
          btn,
          tree,
          reachEl: reachEls[k].reach,
          len: reachEls[k].len,
        });
      });

      fold.appendChild(tree);
      body.appendChild(fold);
      sectionEl.appendChild(body);
    }

    sectionEls.push(sectionEl);
    nav.appendChild(sectionEl);
  });

  function placeMarker(glide = true) {
    const activeChild = childEntries.find((c) => c.value === activeValue);
    const activeSection = activeChild
      ? activeChild.sectionIndex
      : items.findIndex((it) => !it.children && (it.value ?? it.label) === activeValue);
    const head = headBtns[activeSection];
    const on = activeSection >= 0 && head && (items[activeSection]?.children ? openSet.has(activeSection) : true);
    if (!glide) marker.style.transition = "none";
    if (on) {
      marker.style.top = `${head.offsetTop + (head.offsetHeight - MARK) / 2}px`;
      marker.setAttribute("data-on", "");
    } else {
      marker.removeAttribute("data-on");
    }
    if (!glide) {
      void marker.offsetHeight;
      marker.style.transition = "";
    }
  }

  function syncDom() {
    items.forEach((item, i) => {
      const el = sectionEls[i];
      const head = headBtns[i];
      const kids = item.children;
      const isOpen = kids ? openSet.has(i) : false;
      const leafActive = !kids && (item.value ?? item.label) === activeValue;

      if (kids) {
        if (isOpen) el.setAttribute("data-open", "");
        else el.removeAttribute("data-open");
        head.setAttribute("aria-expanded", String(isOpen));
      } else {
        if (leafActive) {
          head.setAttribute("data-active", "");
          head.setAttribute("aria-current", "true");
        } else {
          head.removeAttribute("data-active");
          head.removeAttribute("aria-current");
        }
      }
    });

    childEntries.forEach((entry) => {
      const isOpen = openSet.has(entry.sectionIndex);
      const isActive = entry.value === activeValue;
      entry.tree.setAttribute("aria-hidden", String(!isOpen));
      entry.btn.tabIndex = isOpen ? 0 : -1;
      if (isActive) {
        entry.btn.setAttribute("data-active", "");
        entry.btn.setAttribute("aria-current", "true");
        entry.reachEl.style.strokeDashoffset = "0";
      } else {
        entry.btn.removeAttribute("data-active");
        entry.btn.removeAttribute("aria-current");
        entry.reachEl.style.strokeDashoffset = String(entry.len);
      }
    });

    requestAnimationFrame(() => placeMarker(true));
  }

  function setActive(value, { autoExpand = true, accordion = false } = {}) {
    activeValue = value;
    if (autoExpand) {
      const match = childEntries.find((c) => c.value === value);
      if (match) {
        if (accordion) openSet.clear();
        openSet.add(match.sectionIndex);
      }
    }
    syncDom();
  }

  function setOpenSection(index, { exclusive = true } = {}) {
    if (exclusive) openSet.clear();
    if (index >= 0 && items[index]?.children) openSet.add(index);
    syncDom();
  }

  container.innerHTML = "";
  container.appendChild(nav);
  syncDom();

  const ro = typeof ResizeObserver !== "undefined" ? new ResizeObserver(() => placeMarker(false)) : null;
  ro?.observe(nav);

  return {
    setActive,
    setOpenSection,
    destroy() {
      ro?.disconnect();
      container.innerHTML = "";
    },
  };
}
