/**
 * chart.js - Living Strata D3 chart, Geological Aging Ramp, Core Sample isolation,
 * and synchronized Commit & Automation Strip.
 */

import { THEME } from "./theme.js";

/**
 * Compute continuous perceptual color on the Geological Aging Ramp (Attic Clay -> Sepia -> Aegean Lapis):
 *   t = 0.0 (oldest) -> Attic terracotta oklch(46% 0.14 34)
 *   t = 0.5 (mid)    -> aged sepia oklch(44% 0.07 65)
 *   t = 1.0 (newest) -> Aegean lapis oklch(36% 0.09 248)
 *
 * @param {string} year
 * @param {Array<string>} years
 * @returns {string}
 */
export function geologicalColor(year, years) {
  if (!years || years.length <= 1) return THEME.terracotta;
  const idx = years.indexOf(year);
  if (idx < 0) return THEME.sepia;
  const t = idx / (years.length - 1);

  let l, c, h;
  if (t <= 0.5) {
    const u = t * 2;
    l = 46 + (44 - 46) * u;
    c = 0.14 + (0.07 - 0.14) * u;
    h = 34 + (65 - 34) * u;
  } else {
    const u = (t - 0.5) * 2;
    l = 44 + (36 - 44) * u;
    c = 0.07 + (0.09 - 0.07) * u;
    h = 65 + (248 - 65) * u;
  }
  return `oklch(${l.toFixed(1)}% ${c.toFixed(3)} ${h.toFixed(1)})`;
}

export class ChartRenderer {
  constructor(canvas, options = {}) {
    this.canvas = canvas;
    this.activityCanvas = options.activityCanvas || null;
    this.margin = options.margin || { top: 10, right: 20, bottom: 50, left: 60 };
    this.built = false;
    this.chartWidth = 0;
    this.chartHeight = 0;
    this.xScale = null;
    this.yScale = null;
    this.scrubber = null;
    this.stripScrubber = null;
    this.focusIndex = undefined;
    this.isolatedYear = null;
    this.points = [];
    this.years = [];
    this.vizMode = "chronological";
    this.yScaleMode = "linear";
    this.onHover = options.onHover || null;
    this.onLeave = options.onLeave || null;
    this.onIsolateChange = options.onIsolateChange || null;
  }

  createXScale(points, width) {
    const d3 = window.d3;
    let [minD, maxD] = d3.extent(points, (d) => d.date);
    if (!minD || !maxD) {
      const now = new Date();
      minD = new Date(now.getTime() - 15 * 86400000);
      maxD = new Date(now.getTime() + 15 * 86400000);
    } else if (minD.getTime() === maxD.getTime()) {
      minD = new Date(minD.getTime() - 15 * 86400000);
      maxD = new Date(maxD.getTime() + 15 * 86400000);
    }
    return d3.scaleTime().domain([minD, maxD]).range([0, width]);
  }

  createYScale(points, height, yScaleMode) {
    const d3 = window.d3;
    const maxTotal = Math.max(1, d3.max(points, (d) => d.total) || 1);
    if (yScaleMode === "log") {
      return d3
        .scaleLog()
        .domain([1, Math.max(10, maxTotal * 1.1)])
        .range([height, 0])
        .clamp(true);
    }
    return d3
      .scaleLinear()
      .domain([0, maxTotal * 1.05])
      .range([height, 0]);
  }

  createGradients(defs, years, vizMode) {
    defs.selectAll("linearGradient").remove();

    years.forEach((year, i) => {
      const color =
        vizMode === "identity"
          ? i === 0
            ? THEME.terracotta
            : THEME.lapis
          : geologicalColor(year, years);
      const grad = defs
        .append("linearGradient")
        .attr("id", `grad-${year}`)
        .attr("x1", "0%")
        .attr("y1", "0%")
        .attr("x2", "0%")
        .attr("y2", "100%");
      grad.append("stop").attr("offset", "0%").attr("stop-color", color).attr("stop-opacity", 0.92);
      grad.append("stop").attr("offset", "100%").attr("stop-color", color).attr("stop-opacity", 0.42);
    });

    if (vizMode === "identity") {
      ["original", "refactored"].forEach((id) => {
        const color = id === "original" ? THEME.terracotta : THEME.lapis;
        const grad = defs
          .append("linearGradient")
          .attr("id", `grad-id-${id}`)
          .attr("x1", "0%")
          .attr("y1", "0%")
          .attr("x2", "0%")
          .attr("y2", "100%");
        grad.append("stop").attr("offset", "0%").attr("stop-color", color).attr("stop-opacity", 0.92);
        grad.append("stop").attr("offset", "100%").attr("stop-color", color).attr("stop-opacity", 0.42);
      });
    }
  }

  setIsolatedYear(year) {
    this.isolatedYear = this.isolatedYear === year ? null : year;
    this.applyLayerIsolation(this.isolatedYear);
    if (this.onIsolateChange) this.onIsolateChange(this.isolatedYear);
  }

  applyLayerIsolation(activeYear) {
    const d3 = window.d3;
    if (!this.g) return;
    const layers = this.g.selectAll(".chart-area.layer");
    if (!activeYear) {
      layers.style("opacity", 1);
      return;
    }
    layers.style("opacity", function () {
      return d3.select(this).attr("data-year") === activeYear ? 1 : 0.14;
    });
  }

  renderStackedLayers(
    g,
    stackedData,
    xScale,
    yScale,
    yScaleMode,
    vizMode,
    animDuration,
    reducedMotion
  ) {
    const d3 = window.d3;
    const areaGenerator = d3
      .area()
      .x((d) => xScale(d.data.date))
      .y0((d) => yScale(yScaleMode === "log" ? Math.max(1, d[0]) : d[0]))
      .y1((d) => yScale(yScaleMode === "log" ? Math.max(1, d[1]) : d[1]))
      .curve(d3.curveMonotoneX);

    const layers = g.selectAll(".layer").data(stackedData, (d) => d.key);

    const getFill = (d, i) => {
      if (vizMode === "identity") {
        const id = i === 0 ? "original" : "refactored";
        return `url(#grad-id-${id})`;
      }
      return `url(#grad-${d.key})`;
    };

    const self = this;
    layers
      .enter()
      .append("path")
      .attr("class", "chart-area layer")
      .attr("data-year", (d) => d.key)
      .attr("fill", getFill)
      .attr("d", areaGenerator)
      .style("cursor", "pointer")
      .on("mouseenter", function (_event, d) {
        if (!self.isolatedYear) self.applyLayerIsolation(d.key);
      })
      .on("mouseleave", function () {
        if (!self.isolatedYear) self.applyLayerIsolation(null);
      })
      .on("click", function (_event, d) {
        self.setIsolatedYear(d.key);
      })
      .style("opacity", 0)
      .transition()
      .duration(animDuration)
      .delay((_d, i) => (reducedMotion ? 0 : Math.min(i * 30, 300)))
      .style("opacity", 1);

    layers
      .transition()
      .duration(animDuration)
      .attr("d", areaGenerator)
      .attr("fill", getFill);

    layers.exit().remove();
  }

  renderAxes(g, width, height, xScale, yScale, pointsLength) {
    const d3 = window.d3;
    const yAxis = d3
      .axisLeft(yScale)
      .ticks(5)
      .tickFormat((v) => {
        if (v >= 1000000) return `${(v / 1000000).toFixed(1)}M`;
        if (v >= 1000) return `${(v / 1000).toFixed(1)}k`;
        return Math.round(v);
      })
      .tickSize(-width);

    const yGroup = g.append("g").attr("class", "axis-y").call(yAxis);
    yGroup.selectAll(".tick line").attr("stroke", "rgba(16, 27, 38, 0.12)").attr("stroke-dasharray", "3,3").attr("stroke-opacity", 0.7);
    yGroup.selectAll("text").attr("x", -10).attr("fill", THEME.mist).attr("font-size", "12px").attr("font-family", "inherit");
    yGroup.select(".domain").remove();

    const xAxis = d3
      .axisBottom(xScale)
      .ticks(Math.min(Math.max(pointsLength, 2), 6))
      .tickFormat(d3.timeFormat("%Y"));

    const xGroup = g.append("g").attr("class", "axis-x").attr("transform", `translate(0,${height})`).call(xAxis);
    xGroup.selectAll("text").attr("y", 15).attr("fill", THEME.mist).attr("font-size", "12px").attr("letter-spacing", "0.05em").attr("font-family", "inherit");
    xGroup.select(".domain").attr("stroke", "rgba(16, 27, 38, 0.15)");
    xGroup.selectAll(".tick line").attr("stroke", "rgba(16, 27, 38, 0.15)");

    g.append("text")
      .attr("class", "axis-label")
      .attr("x", width / 2)
      .attr("y", height + 40)
      .attr("fill", THEME.frost)
      .attr("font-size", "12px")
      .attr("text-anchor", "middle")
      .text("Time");

    g.append("text")
      .attr("class", "axis-label")
      .attr("transform", "rotate(-90)")
      .attr("x", -height / 2)
      .attr("y", -45)
      .attr("fill", THEME.frost)
      .attr("font-size", "12px")
      .attr("text-anchor", "middle")
      .text("Lines of Code");
  }

  renderActivityStrip(points, xScale, chartWidth) {
    if (!this.activityCanvas) return;
    const d3 = window.d3;
    const svg = d3.select(this.activityCanvas);
    svg.selectAll("*").remove();

    const width = this.activityCanvas.clientWidth || this.canvas.clientWidth;
    const height = this.activityCanvas.clientHeight || 110;
    if (!width || !height) return;

    const ih = height - 28;
    const g = svg.append("g").attr("transform", `translate(${this.margin.left},12)`);

    const maxCommits = Math.max(1, d3.max(points, (d) => d.commits_in_month || 0));
    const maxAuthors = Math.max(1, d3.max(points, (d) => d.unique_authors_in_month || 0));

    const yCommits = d3.scaleLinear().domain([0, maxCommits * 1.15]).range([ih, 0]);
    const yAuthors = d3.scaleLinear().domain([0, maxAuthors * 1.2]).range([ih, 0]);

    const barW = Math.max(1.5, Math.min(8, chartWidth / Math.max(points.length, 1) - 1));

    // Total commits bars
    g.selectAll(".act-bar")
      .data(points)
      .enter()
      .append("rect")
      .attr("class", "act-bar")
      .attr("x", (d) => xScale(d.date) - barW / 2)
      .attr("y", (d) => yCommits(d.commits_in_month || 0))
      .attr("width", barW)
      .attr("height", (d) => Math.max(0, ih - yCommits(d.commits_in_month || 0)))
      .attr("fill", "rgba(16, 27, 38, 0.25)");

    // Bot commits overlay
    g.selectAll(".act-bot")
      .data(points.filter((d) => (d.bot_commits || 0) > 0))
      .enter()
      .append("rect")
      .attr("class", "act-bot")
      .attr("x", (d) => xScale(d.date) - barW / 2)
      .attr("y", (d) => yCommits(d.bot_commits))
      .attr("width", barW)
      .attr("height", (d) => Math.max(0, ih - yCommits(d.bot_commits)))
      .attr("fill", THEME.lapis);

    // AI commits overlay
    g.selectAll(".act-ai")
      .data(points.filter((d) => (d.ai_commits || 0) > 0))
      .enter()
      .append("rect")
      .attr("class", "act-ai")
      .attr("x", (d) => xScale(d.date) - barW / 2)
      .attr("y", (d) => yCommits((d.bot_commits || 0) + d.ai_commits))
      .attr("width", barW)
      .attr("height", (d) => Math.max(0, yCommits(d.bot_commits || 0) - yCommits((d.bot_commits || 0) + d.ai_commits)))
      .attr("fill", THEME.terracotta);

    // Unique authors line
    if (points.length > 1) {
      const authorLine = d3
        .line()
        .x((d) => xScale(d.date))
        .y((d) => yAuthors(d.unique_authors_in_month || 0))
        .curve(d3.curveMonotoneX);

      g.append("path")
        .datum(points)
        .attr("fill", "none")
        .attr("stroke", THEME.sepia)
        .attr("stroke-width", 1.5)
        .attr("d", authorLine);
    }

    // Bulk event markers at top
    g.selectAll(".bulk-mark")
      .data(points.filter((d) => d.is_bulk_event_suspected))
      .enter()
      .append("circle")
      .attr("class", "bulk-mark")
      .attr("cx", (d) => xScale(d.date))
      .attr("cy", 2)
      .attr("r", 2.5)
      .attr("fill", THEME.terracotta);

    const yAxis = d3.axisLeft(yCommits).ticks(3).tickFormat((v) => Math.round(v));
    const yG = g.append("g").call(yAxis);
    yG.selectAll("text").attr("fill", THEME.mist).attr("font-size", "12px");
    yG.selectAll("path, line").attr("stroke", "rgba(16, 27, 38, 0.15)");

    this.stripScrubber = g
      .append("line")
      .attr("class", "strip-scrubber-line hidden")
      .attr("y1", 0)
      .attr("y2", ih)
      .attr("stroke", "rgba(168, 50, 36, 0.75)")
      .attr("stroke-width", 1.2);

    // Bidirectional Activity Ribbon scrub + proximity highlight on #activity-strip
    const bisect = d3.bisector((d) => d.date).left;
    const self = this;
    const actBars = g.selectAll(".act-bar");

    const highlightStripIdx = (idx) => {
      actBars.attr("fill", (_d, i) => {
        const dist = Math.abs(i - idx);
        return dist === 0 ? THEME.terracotta : dist <= 3 ? THEME.sepia : "rgba(16, 27, 38, 0.25)";
      });
    };

    svg
      .attr("tabindex", "0")
      .attr("role", "slider")
      .attr("aria-label", "Monthly commit activity ribbon")
      .on("mousemove.strip", function (event) {
        const [mouseX] = d3.pointer(event, g.node());
        if (mouseX < 0 || mouseX > chartWidth) return;
        const date = xScale.invert(mouseX);
        const idx = bisect(points, date, 1);
        const d0 = points[idx - 1];
        const d1 = points[idx];
        if (!d0 && !d1) return;
        const chosenIdx = !d0 ? idx : !d1 ? idx - 1 : date - d0.date > d1.date - date ? idx : idx - 1;
        const d = points[chosenIdx];
        const snappedX = xScale(d.date);
        self.stripScrubber.attr("x1", snappedX).attr("x2", snappedX).classed("hidden", false);
        if (self.scrubber) self.scrubber.attr("x1", snappedX).attr("x2", snappedX).classed("hidden", false);
        highlightStripIdx(chosenIdx);
        if (self.onHover) self.onHover(d, snappedX + self.margin.left, null, chosenIdx);
      })
      .on("mouseleave.strip", () => {
        actBars.attr("fill", "rgba(16, 27, 38, 0.25)");
        self.stripScrubber.classed("hidden", true);
        if (self.scrubber) self.scrubber.classed("hidden", true);
        if (self.onLeave) self.onLeave();
      });
  }

  setupInteractivity(g, width, height, xScale) {
    const d3 = window.d3;
    const scrubber = g
      .append("line")
      .attr("class", "scrubber-line hidden")
      .attr("y1", 0)
      .attr("y2", height)
      .attr("stroke", "rgba(168, 50, 36, 0.65)")
      .attr("stroke-width", 1.2);
    this.scrubber = scrubber;

    const bisect = d3.bisector((d) => d.date).left;
    const self = this;

    // Overlay sits behind layers for hover/scrub, or use mousemove on g itself so layers still receive clicks!
    g.append("rect")
      .attr("width", width)
      .attr("height", height)
      .attr("fill", "transparent")
      .attr("tabindex", "0")
      .attr("role", "img")
      .attr("aria-label", "Chart of code composition by year. Use Arrow Left and Arrow Right to navigate snapshots.")
      .lower();

    g.on("mousemove.scrub", function (event) {
      const [mouseX, mouseY] = d3.pointer(event, g.node());
      if (mouseX < 0 || mouseX > width) return;
      const date = xScale.invert(mouseX);
      const idx = bisect(self.points, date, 1);
      const d0 = self.points[idx - 1];
      const d1 = self.points[idx];
      if (!d0 && !d1) return;

      let chosenIdx;
      if (!d0) chosenIdx = idx;
      else if (!d1) chosenIdx = idx - 1;
      else chosenIdx = date - d0.date > d1.date - date ? idx : idx - 1;

      const d = self.points[chosenIdx];
      const snappedX = xScale(d.date);
      scrubber.attr("x1", snappedX).attr("x2", snappedX).classed("hidden", false);
      if (self.stripScrubber) {
        self.stripScrubber.attr("x1", snappedX).attr("x2", snappedX).classed("hidden", false);
      }

      if (self.onHover) {
        self.onHover(d, snappedX + self.margin.left, mouseY + self.margin.top, chosenIdx);
      }
    }).on("mouseleave.scrub", () => {
      scrubber.classed("hidden", true);
      if (self.stripScrubber) self.stripScrubber.classed("hidden", true);
      if (self.onLeave) self.onLeave();
    });

    g.select("rect[tabindex='0']")
      .on("focus", () => {
        if (self.focusIndex === undefined || self.focusIndex >= self.points.length) {
          self.focusIndex = self.points.length - 1;
        }
        self.updateFocusPoint(xScale, scrubber);
      })
      .on("blur", () => {
        scrubber.classed("hidden", true);
        if (self.stripScrubber) self.stripScrubber.classed("hidden", true);
        if (self.onLeave) self.onLeave();
      })
      .on("keydown", (event) => {
        if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
          event.preventDefault();
          const len = self.points.length;
          if (len === 0) return;
          if (self.focusIndex === undefined) self.focusIndex = len - 1;
          self.focusIndex =
            event.key === "ArrowLeft"
              ? Math.max(0, self.focusIndex - 1)
              : Math.min(len - 1, self.focusIndex + 1);
          self.updateFocusPoint(xScale, scrubber);
        }
      });
  }

  updateFocusPoint(xScale, scrubber) {
    const d = this.points[this.focusIndex];
    if (!d) return;
    const snappedX = xScale(d.date);
    scrubber.attr("x1", snappedX).attr("x2", snappedX).classed("hidden", false);
    if (this.stripScrubber) {
      this.stripScrubber.attr("x1", snappedX).attr("x2", snappedX).classed("hidden", false);
    }
    if (this.onHover) {
      this.onHover(d, snappedX + this.margin.left, null, this.focusIndex);
    }
  }

  render({
    points,
    years,
    vizMode,
    yScaleMode,
    milestones = [],
    animDuration = 800,
    reducedMotion = false,
  }) {
    this.points = points;
    this.years = years;
    this.vizMode = vizMode;
    this.yScaleMode = yScaleMode;
    this.isolatedYear = null;
    if (this.onIsolateChange) this.onIsolateChange(null);

    const width = this.canvas.clientWidth;
    const height = this.canvas.clientHeight;
    if (!width || !height) return;

    const chartWidth = width - this.margin.left - this.margin.right;
    const chartHeight = height - this.margin.top - this.margin.bottom;

    const d3 = window.d3;
    const svg = d3.select(this.canvas);
    const needsBuild = !this.built;
    const dimsChanged = this.chartWidth !== chartWidth || this.chartHeight !== chartHeight;

    this.focusIndex = undefined;

    if (needsBuild || dimsChanged) {
      svg.selectAll("*").remove();
      svg.append("defs");
      this.g = svg
        .append("g")
        .attr("class", "chart-container")
        .attr("transform", `translate(${this.margin.left},${this.margin.top})`);
      this.chartWidth = chartWidth;
      this.chartHeight = chartHeight;
      this.built = true;
    }

    const g = this.g;
    g.selectAll("g.axis-y, g.axis-x, .milestone-marker, path.layer, .scrubber-line, rect[fill='transparent'], text.axis-label").remove();

    const xScale = this.createXScale(points, chartWidth);
    this.xScale = xScale;

    const yScale = this.createYScale(points, chartHeight, yScaleMode);
    this.yScale = yScale;

    this.createGradients(svg.select("defs"), years, vizMode);

    const stackGenerator = d3.stack().keys(years);
    const stackedData = stackGenerator(points);

    this.renderStackedLayers(g, stackedData, xScale, yScale, yScaleMode, vizMode, animDuration, reducedMotion);
    this.renderAxes(g, chartWidth, chartHeight, xScale, yScale, points.length);
    this.renderActivityStrip(points, xScale, chartWidth);
    this.setupInteractivity(g, chartWidth, chartHeight, xScale);
  }
}
