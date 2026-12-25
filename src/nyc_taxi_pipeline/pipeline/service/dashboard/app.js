/* Interactive NYC Taxi Pipeline V2 Dashboard — Closewise Design System */
(() => {
  "use strict";

  // ==================== REAL RUN & FIXTURE SNAPSHOTS ====================
  const DATASETS = {
    "tlc-20261224-133839-f9301031": {
      label: "tlc-20261224 (08:00–08:15)",
      subtitle: "Live V2 E2E Run · Window 08:00–08:15 EST · 0 Restarts",
      clock: { status: "STOPPED", at: "2025-01-20 08:15 EST", speed: "20x" },
      kpis: {
        requests: 484, requestsDelta: "↑ 12.4%",
        pickups: 238, pickupsDelta: "↑ 8.1%",
        completed: 41, completedDelta: "0 delta",
        reconcileRate: "100.0%", reconcileBadge: "EXACT MATCH", batchTime: "Batch 64.3s",
      },
      trends: {
        labels: ["08:00", "08:02", "08:04", "08:06", "08:08", "08:10", "08:12", "08:14"],
        requests: [38, 54, 62, 74, 86, 68, 56, 46],
        pickups:  [14, 24, 30, 34, 42, 36, 32, 26],
        baseline: [44, 46, 48, 50, 52, 50, 48, 45],
        dropoffs: [0,  2,  4,  7,  9,  8,  6,  5],
        completed:[0,  2,  4,  7,  9,  8,  6,  5],
        highlightIdx: 4,
      },
      breakdowns: {
        requests: [
          { name: "Solo Active",   count: 198, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Waiting H3",    count: 128, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Awaiting Ext",  count: 117, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Completed",     count: 41,  cls: "seg-hatched",  swatch: "#111115" },
        ],
        trips: [
          { name: "Active Solo",    count: 198, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Completed",      count: 41,  cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Shared (H3)",    count: 0,   cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Outbox Backlog", count: 0,   cls: "seg-hatched",  swatch: "#111115" },
        ],
        olap: [
          { name: "S1 Accepted",  count: 484, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "S2 Pickups",   count: 238, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "S2 Dropoffs",  count: 41,  cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Serving 60m",  count: 238, cls: "seg-hatched",  swatch: "#111115" },
        ],
      },
      zones: [
        { id: 161, name: "Midtown Center", borough: "Manhattan", req: 64, base: 48.5, stage: "BASELINE", comp: 82, delta: 0, color: "#ede9fe", ink: "#6d28d9" },
        { id: 236, name: "Upper East Side North", borough: "Manhattan", req: 58, base: 51.0, stage: "EQUAL", comp: 76, delta: 0, color: "#dcfce7", ink: "#047857" },
        { id: 237, name: "Upper East Side South", borough: "Manhattan", req: 52, base: 44.0, stage: "SPIKE", comp: 71, delta: 0, color: "#fef3c7", ink: "#b45309" },
        { id: 162, name: "Midtown East", borough: "Manhattan", req: 49, base: 46.0, stage: "EQUAL", comp: 68, delta: 0, color: "#e0f2fe", ink: "#0369a1" },
        { id: 230, name: "Times Sq/Theatre District", borough: "Manhattan", req: 44, base: 39.2, stage: "EQUAL", comp: 65, delta: 0, color: "#ede9fe", ink: "#6d28d9" },
        { id: 138, name: "LaGuardia Airport", borough: "Queens", req: 37, base: 34.0, stage: "EQUAL", comp: 59, delta: 0, color: "#dcfce7", ink: "#047857" },
        { id: 186, name: "Penn Station/Madison Sq", borough: "Manhattan", req: 35, base: 33.5, stage: "EQUAL", comp: 62, delta: 0, color: "#e0f2fe", ink: "#0369a1" },
        { id: 181, name: "Park Slope", borough: "Brooklyn", req: 0, base: 2.0, stage: "ZERO", comp: 100, delta: 0, color: "#f3f4f6", ink: "#4b5563" },
      ],
      windows: [
        { slot: "W1", time: "08:00", dots: ["#7c3aed", "#10b981", "#f59e0b"], active: true },
        { slot: "W2", time: "08:15", dots: ["#10b981", "#06b6d4"] },
        { slot: "W3", time: "08:30", dots: ["#06b6d4"] },
        { slot: "W4", time: "08:45", dots: ["#d1d5db"] },
        { slot: "W5", time: "09:00", dots: ["#d1d5db"] },
      ],
      timeline: [
        { time: "08:01:15", end: "08:01:30", title: "Spike 15s · Zone 237", sub: "Spark S1 · R=14 > 2×6 · ratio 2.3x", status: "live", statusText: "Live now", role: "STREAM S1", roleCls: "role-s1" },
        { time: "08:06:12", end: "08:06:12", title: "Baseline Crossing · Zone 161", sub: "Midtown Center · 64 req > B1 48.5", status: "ok", statusText: "Confirmed", role: "STREAM S1", roleCls: "role-s1" },
        { time: "08:14:40", end: "08:15:00", title: "Serving View 60m Updated", sub: "238 rolling pickups · 0 DB queue", status: "info", statusText: "Active 60m", role: "STREAM S2", roleCls: "role-s2" },
        { time: "08:15:00", end: "08:16:04", title: "Batch 15m Publication Barrier", sub: "B1+B2+B3 published in 64.3s · exact_match", status: "done", statusText: "✓ Done", role: "BATCH 15M", roleCls: "role-batch" },
      ],
    },

    "case-01": {
      label: "Fixture: case-01 (Baseline+Spike)",
      subtitle: "15m Boundary Fixture · B1=3.0 · Spike ratio 3.0x · H3 100m vs 520m",
      clock: { status: "READY", at: "2025-01-20 08:15 EST", speed: "20x" },
      kpis: {
        requests: 9, requestsDelta: "↑ 200.0%",
        pickups: 2, pickupsDelta: "1 shared + 1 solo",
        completed: 2, completedDelta: "0 delta",
        reconcileRate: "100.0%", reconcileBadge: "EXACT MATCH", batchTime: "Window 08:00",
      },
      trends: {
        labels: ["08:00", "08:01", "08:02", "08:03", "08:04", "08:08", "08:12", "08:14"],
        requests: [0, 8, 1, 0, 0, 0, 0, 0],
        pickups:  [0, 2, 0, 0, 0, 0, 0, 0],
        baseline: [3, 3, 3, 3, 3, 3, 3, 3],
        dropoffs: [0, 0, 0, 1, 2, 0, 0, 0],
        completed:[0, 0, 0, 0, 2, 0, 0, 0],
        highlightIdx: 1,
      },
      breakdowns: {
        requests: [
          { name: "Shared (H3)",  count: 2, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Solo (>500m)", count: 1, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Non-eligible", count: 6, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Next 08:15",   count: 1, cls: "seg-hatched",  swatch: "#111115" },
        ],
        trips: [
          { name: "Shared Trip", count: 1, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Solo Trip",   count: 1, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Dropoffs",    count: 3, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Completed",   count: 2, cls: "seg-hatched",  swatch: "#111115" },
        ],
        olap: [
          { name: "Requests S1", count: 9, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Pickups S2",  count: 2, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Dropoffs S2", count: 3, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Serving 60m", count: 2, cls: "seg-hatched",  swatch: "#111115" },
        ],
      },
      zones: [
        { id: 161, name: "Midtown Center", borough: "Manhattan", req: 9, base: 3.0, stage: "SPIKE", comp: 100, delta: 0, color: "#fef3c7", ink: "#b45309" },
      ],
      windows: [
        { slot: "W1", time: "08:00", dots: ["#ef4444", "#7c3aed", "#10b981"], active: true },
        { slot: "W2", time: "08:15", dots: ["#06b6d4"] },
        { slot: "W3", time: "08:30", dots: [] },
        { slot: "W4", time: "08:45", dots: [] },
        { slot: "W5", time: "09:00", dots: [] },
      ],
      timeline: [
        { time: "08:01:15", end: "08:01:30", title: "Spike 15s · Zone 161", sub: "R=6 > 2×2 & > 5 · ratio=3.0 (after r9 grace)", status: "live", statusText: "Live now", role: "STREAM S1", roleCls: "role-s1" },
        { time: "08:01:18", end: "08:01:18", title: "Baseline Crossing · Zone 161", sub: "Triggered at r4 (prev 3 <= 3.0 < 4)", status: "ok", statusText: "Confirmed", role: "STREAM S1", roleCls: "role-s1" },
        { time: "08:01:12", end: "08:04:12", title: "H3 Shared Match (r1 + r2)", sub: "100m <= 500m · r3 (520m) routed solo", status: "info", statusText: "0 PostGIS", role: "H3 RAM", roleCls: "role-h3" },
        { time: "08:15:00", end: "08:15:00", title: "Half-Open Boundary [08:00, 08:15)", sub: "r10 at 08:15:00 isolated to Window W2", status: "done", statusText: "✓ Done", role: "BATCH 15M", roleCls: "role-batch" },
      ],
    },

    "case-02": {
      label: "Fixture: case-02 (W09 Edge Cases)",
      subtitle: "Adversarial Fixture · Out-of-order · Multi-zone Tie · Increase-from-zero",
      clock: { status: "READY", at: "2025-01-20 08:15 EST", speed: "20x" },
      kpis: {
        requests: 9, requestsDelta: "1 dup · 1 bad",
        pickups: 1, pickupsDelta: "1 shared trip",
        completed: 1, completedDelta: "2 tied zones",
        reconcileRate: "100.0%", reconcileBadge: "W09 EQUAL", batchTime: "P01 Guarded",
      },
      trends: {
        labels: ["08:00", "08:01", "08:02", "08:03", "08:04", "08:06", "08:10", "08:12"],
        requests: [0, 2, 0, 6, 1, 0, 0, 0],
        pickups:  [0, 0, 1, 0, 0, 0, 0, 0],
        baseline: [1, 1, 1, 1, 1, 1, 1, 1],
        dropoffs: [0, 0, 0, 0, 0, 2, 0, 0],
        completed:[0, 0, 0, 0, 0, 1, 0, 0],
        highlightIdx: 3,
      },
      breakdowns: {
        requests: [
          { name: "Accepted",        count: 13, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Duplicate ID",    count: 1,  cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Malformed JSON",  count: 1,  cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Late After Final",count: 1,  cls: "seg-hatched",  swatch: "#111115" },
        ],
        trips: [
          { name: "Zone 161 Comp", count: 1, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Zone 230 Comp", count: 1, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Wrong Member",  count: 1, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Global Comp",   count: 1, cls: "seg-hatched",  swatch: "#111115" },
        ],
        olap: [
          { name: "Zone 230 Req", count: 7, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Zone 161 Req", count: 2, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Dropoffs",     count: 2, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Zero Zone 236",count: 0, cls: "seg-hatched",  swatch: "#111115" },
        ],
      },
      zones: [
        { id: 230, name: "Times Sq/Theatre District", borough: "Manhattan", req: 7, base: 0.0, stage: "SPIKE", comp: 100, delta: 0, color: "#fef3c7", ink: "#b45309" },
        { id: 161, name: "Midtown Center", borough: "Manhattan", req: 2, base: 1.0, stage: "BASELINE", comp: 100, delta: 0, color: "#ede9fe", ink: "#6d28d9" },
        { id: 236, name: "Upper East Side North", borough: "Manhattan", req: 0, base: 0.0, stage: "ZERO", comp: 100, delta: 0, color: "#e0f2fe", ink: "#0369a1" },
      ],
      windows: [
        { slot: "W1", time: "08:00", dots: ["#ef4444", "#f59e0b", "#10b981"], active: true },
        { slot: "W2", time: "08:15", dots: [] },
        { slot: "W3", time: "08:30", dots: [] },
        { slot: "W4", time: "08:45", dots: [] },
        { slot: "W5", time: "09:00", dots: [] },
      ],
      timeline: [
        { time: "08:03:15", end: "08:03:30", title: "Spike From Zero · Zone 230", sub: "0 -> 6 req (> M=5) · ratio=NULL · increase_from_zero", status: "live", statusText: "Live now", role: "STREAM S1", roleCls: "role-s1" },
        { time: "08:06:00", end: "08:06:00", title: "Multi-Zone Tie Resolved (W09)", sub: "Early dropoffs + intruder rejected · Global=1", status: "ok", statusText: "Confirmed", role: "STREAM S2", roleCls: "role-s2" },
        { time: "08:12:00", end: "08:12:00", title: "Late Event Quarantined (P01)", sub: "c02-req-late-after-final -> late_after_final", status: "done", statusText: "✓ Guarded", role: "ADMISSION", roleCls: "role-batch" },
      ],
    },
  };

  // ==================== STATE ====================
  let currentKey = "tlc-20261224-133839-f9301031";
  let currentBreakdown = "requests";
  let currentFilter = "all";
  let currentBorough = "ALL";
  let searchQuery = "";
  let selectedZones = new Set();
  let activeSeries = new Set(["requests", "pickups", "baseline", "dropoffs", "completed"]);
  let activeHighlightIdx = 4;
  let activeWindowIdx = 0;
  let liveApiAvailable = false;

  const SERIES_META = [
    { key: "requests",  label: "Requests (S1)", color: "#7c3aed" },
    { key: "pickups",   label: "Pickups (S2)",  color: "#06b6d4" },
    { key: "baseline",  label: "Baseline (B1)", color: "#10b981" },
    { key: "dropoffs",  label: "Dropoffs",      color: "#f59e0b" },
    { key: "completed", label: "Completed",     color: "#111115" },
  ];

  const $ = (id) => document.getElementById(id);

  function showToast(message) {
    const t = $("toast");
    t.textContent = message;
    t.hidden = false;
    clearTimeout(showToast._timer);
    showToast._timer = setTimeout(() => { t.hidden = true; }, 2800);
  }

  function currentData() {
    return DATASETS[currentKey];
  }

  // ==================== RENDER KPIS & HEADER ====================
  function renderHeaderAndKpis() {
    const d = currentData();
    $("pageSubtitle").innerHTML = `${d.subtitle} &middot; <span class="mono" id="lastUpdated">Updated ${new Date().toLocaleTimeString()}</span>`;
    $("kpiRequests").textContent = d.kpis.requests.toLocaleString();
    $("kpiRequestsDelta").textContent = d.kpis.requestsDelta;
    $("kpiPickups").textContent = d.kpis.pickups.toLocaleString();
    $("kpiPickupsDelta").textContent = d.kpis.pickupsDelta;
    $("kpiCompleted").textContent = d.kpis.completed.toLocaleString();
    $("kpiCompletedDelta").textContent = d.kpis.completedDelta;
    $("kpiReconcileRate").textContent = d.kpis.reconcileRate;
    $("kpiReconcileBadge").textContent = d.kpis.reconcileBadge;
    $("kpiBatchTime").textContent = d.kpis.batchTime;

    $("simStateBadge").textContent = d.clock.status;
    $("simClockReadout").textContent = d.clock.at;
    $("simSpeedReadout").textContent = d.clock.speed;
    $("navAlertCount").textContent = d.timeline.filter((x) => x.role === "STREAM S1").length;
  }

  // ==================== SMOOTH SVG SPLINE CHART (CLOSEWISE HATCHED HIGHLIGHT) ====================
  function smoothPath(points) {
    if (points.length < 2) return "";
    let d = `M ${points[0][0].toFixed(1)} ${points[0][1].toFixed(1)}`;
    for (let i = 0; i < points.length - 1; i++) {
      const [x0, y0] = points[i];
      const [x1, y1] = points[i + 1];
      const cx = (x0 + x1) / 2;
      d += ` C ${cx.toFixed(1)} ${y0.toFixed(1)}, ${cx.toFixed(1)} ${y1.toFixed(1)}, ${x1.toFixed(1)} ${y1.toFixed(1)}`;
    }
    return d;
  }

  function renderChart() {
    const d = currentData().trends;
    const svg = $("trendChartSvg");
    const W = 760, H = 250;
    const padL = 36, padR = 18, padT = 18, padB = 34;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const n = d.labels.length;
    if (activeHighlightIdx >= n) activeHighlightIdx = d.highlightIdx;

    const allVals = [];
    SERIES_META.forEach((s) => {
      if (activeSeries.has(s.key)) allVals.push(...d[s.key]);
    });
    const maxVal = Math.max(10, ...allVals) * 1.15;
    const xAt = (i) => padL + (plotW * i) / Math.max(1, n - 1);
    const yAt = (v) => padT + plotH - (v / maxVal) * plotH;

    let html = `
      <defs>
        <pattern id="hatchLavender" width="7" height="7" patternTransform="rotate(45 0 0)" patternUnits="userSpaceOnUse">
          <rect width="7" height="7" fill="#ede9fe" fill-opacity="0.55"/>
          <line x1="0" y1="0" x2="0" y2="7" stroke="#c4b5fd" stroke-width="2.2"/>
        </pattern>
      </defs>
    `;

    // Horizontal gridlines
    for (let step = 0; step <= 4; step++) {
      const val = (maxVal * step) / 4;
      const y = yAt(val);
      html += `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#edf0f4" stroke-width="1"/>`;
      html += `<text x="${padL - 8}" y="${(y + 3.5).toFixed(1)}" text-anchor="end" font-family="JetBrains Mono, monospace" font-size="10" fill="#9ca3af">${Math.round(val)}</text>`;
    }

    // Closewise signature vertical hatched lavender band on highlighted column
    const hx = xAt(activeHighlightIdx);
    const bandW = Math.min(44, plotW / n);
    html += `<rect x="${(hx - bandW / 2).toFixed(1)}" y="${padT}" width="${bandW.toFixed(1)}" height="${plotH}" rx="8" fill="url(#hatchLavender)"/>`;

    // Smooth curves
    SERIES_META.forEach((s) => {
      if (!activeSeries.has(s.key)) return;
      const pts = d[s.key].map((v, i) => [xAt(i), yAt(v)]);
      html += `<path d="${smoothPath(pts)}" fill="none" stroke="${s.color}" stroke-width="2.3" stroke-linecap="round"/>`;
      // Ringed highlight dot at active index
      const [px, py] = pts[activeHighlightIdx];
      html += `<circle cx="${px.toFixed(1)}" cy="${py.toFixed(1)}" r="4.8" fill="#ffffff" stroke="${s.color}" stroke-width="2.4"/>`;
    });

    // X-axis ticks + inverted solid black pill on active label
    d.labels.forEach((lbl, i) => {
      const x = xAt(i);
      const isAct = i === activeHighlightIdx;
      if (isAct) {
        html += `<rect x="${(x - 24).toFixed(1)}" y="${H - 25}" width="48" height="20" rx="10" fill="#111115"/>`;
        html += `<text x="${x.toFixed(1)}" y="${H - 11.5}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="10" font-weight="700" fill="#ffffff">${lbl}</text>`;
      } else {
        html += `<text x="${x.toFixed(1)}" y="${H - 11.5}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="10" fill="#9ca3af">${lbl}</text>`;
      }
      // Invisible hover/click hit column
      const colW = plotW / Math.max(1, n - 1);
      html += `<rect class="chart-hit" data-idx="${i}" x="${(x - colW / 2).toFixed(1)}" y="${padT}" width="${colW.toFixed(1)}" height="${plotH + 28}" fill="transparent" style="cursor:pointer"/>`;
    });

    svg.innerHTML = html;

    // Bind interactive hover/click on columns
    svg.querySelectorAll(".chart-hit").forEach((el) => {
      el.addEventListener("mouseenter", () => {
        activeHighlightIdx = Number(el.dataset.idx);
        renderChart();
        renderTooltip();
      });
      el.addEventListener("click", () => {
        activeHighlightIdx = Number(el.dataset.idx);
        renderChart();
        renderTooltip();
      });
    });
    renderTooltip();
  }

  function renderTooltip() {
    const d = currentData().trends;
    const tt = $("chartTooltip");
    const i = activeHighlightIdx;
    const req = d.requests[i] || 0;
    const base = d.baseline[i] || 1;
    const pct = Math.round(((req - base) / Math.max(1, base)) * 100);
    const pctText = `${pct >= 0 ? "+" : ""}${pct}% vs B1`;
    const pctCls = pct >= 0 ? "delta-green" : "delta-amber";

    let rowsHtml = "";
    SERIES_META.forEach((s) => {
      if (!activeSeries.has(s.key)) return;
      rowsHtml += `
        <div class="tt-row">
          <span class="tt-left"><span class="dot" style="background:${s.color}"></span>${s.label}</span>
          <span class="tt-val">${d[s.key][i]}</span>
        </div>`;
    });

    tt.innerHTML = `
      <div class="tt-head">
        <span class="tt-title mono">At ${d.labels[i]}</span>
        <span class="delta-pill ${pctCls} mono">${pctText}</span>
      </div>
      ${rowsHtml}
    `;
    const n = d.labels.length;
    const frac = i / Math.max(1, n - 1);
    tt.style.left = frac > 0.62 ? "auto" : `${Math.min(68, frac * 84 + 7)}%`;
    tt.style.right = frac > 0.62 ? `${Math.max(4, (1 - frac) * 78 + 8)}%` : "auto";
    tt.hidden = false;
  }

  // ==================== REQUEST BREAKDOWN (CLOSEWISE HATCHED SEGMENTED BAR) ====================
  function renderBreakdown() {
    const items = currentData().breakdowns[currentBreakdown] || [];
    const total = items.reduce((acc, it) => acc + it.count, 0) || 1;

    $("breakdownLeaders").innerHTML = items.map((it) => {
      const pct = Math.max(10, (it.count / total) * 100);
      return `
        <div class="leader-col" style="flex: ${pct} 1 0%">
          <span class="leader-label" title="${it.name}">${it.name}</span>
          <span class="leader-stem"></span>
        </div>`;
    }).join("");

    $("breakdownBar").innerHTML = items.map((it) => {
      const rawPct = (it.count / total) * 100;
      const flexPct = Math.max(10, rawPct);
      return `<div class="bar-seg ${it.cls}" style="flex: ${flexPct} 1 0%" title="${it.name}: ${it.count}">${rawPct.toFixed(1)}%</div>`;
    }).join("");

    $("breakdownLegend").innerHTML = items.map((it) => {
      const rawPct = (it.count / total) * 100;
      const swatchStyle = it.cls === "seg-hatched"
        ? "background:#111115; background-image:repeating-linear-gradient(-45deg,rgba(255,255,255,.3) 0 2px,transparent 2px 5px)"
        : `background:${it.swatch}`;
      return `
        <div class="legend-row">
          <span class="swatch" style="${swatchStyle}"></span>
          <span class="legend-name">${it.name}</span>
          <span class="legend-count">${it.count.toLocaleString()}</span>
          <span class="legend-pct">${rawPct.toFixed(1)}%</span>
        </div>`;
    }).join("");
  }

  // ==================== ZONE RECONCILIATION TABLE ====================
  function filteredZones() {
    return currentData().zones.filter((z) => {
      if (currentBorough !== "ALL" && z.borough !== currentBorough) return false;
      if (currentFilter === "equal" && z.stage !== "EQUAL") return false;
      if (currentFilter === "alert" && z.stage !== "SPIKE" && z.stage !== "BASELINE") return false;
      if (currentFilter === "zero" && z.stage !== "ZERO") return false;
      if (searchQuery) {
        const hay = `${z.id} ${z.name} ${z.borough} ${z.stage}`.toLowerCase();
        if (!hay.includes(searchQuery)) return false;
      }
      return true;
    });
  }

  function renderTable() {
    const all = currentData().zones;
    $("zoneCountPill").textContent = all.length;
    $("tabAllCount").textContent = all.length;
    $("tabEqualCount").textContent = all.filter((z) => z.stage === "EQUAL").length;
    $("tabAlertCount").textContent = all.filter((z) => z.stage === "SPIKE" || z.stage === "BASELINE").length;
    $("tabZeroCount").textContent = all.filter((z) => z.stage === "ZERO").length;

    const rows = filteredZones();
    const tbody = $("zoneTableBody");
    if (!rows.length) {
      tbody.innerHTML = `<tr><td colspan="6" style="text-align:center;color:#9ca3af;padding:24px;">No matching zones for current filter</td></tr>`;
      return;
    }

    const stageCls = { EQUAL: "stage-equal", BASELINE: "stage-baseline", SPIKE: "stage-spike", ZERO: "stage-zero" };
    const barCol = { EQUAL: "#10b981", BASELINE: "#7c3aed", SPIKE: "#f59e0b", ZERO: "#06b6d4" };

    tbody.innerHTML = rows.map((z) => {
      const checked = selectedZones.has(z.id) ? "checked" : "";
      return `
        <tr>
          <td class="col-check"><input type="checkbox" class="row-check" data-id="${z.id}" ${checked} aria-label="Select zone ${z.id}"/></td>
          <td>
            <div class="zone-cell">
              <div class="zone-avatar" style="background:${z.color};color:${z.ink}">#${z.id}</div>
              <div>
                <div class="zone-name">${z.name}</div>
                <div class="zone-sub">${z.borough} &middot; B1 ${z.base.toFixed(1)}</div>
              </div>
            </div>
          </td>
          <td class="mono" style="font-weight:700">${z.req.toLocaleString()}</td>
          <td><span class="stage-pill ${stageCls[z.stage]}">${z.stage}</span></td>
          <td>
            <div class="prob-cell">
              <div class="prob-track"><div class="prob-fill" style="width:${z.comp}%;background:${barCol[z.stage]}"></div></div>
              <span class="mono" style="font-size:11.5px;color:#4b5563">${z.comp}%</span>
            </div>
          </td>
          <td class="col-right mono" style="font-weight:600;color:${z.delta === 0 ? "#047857" : "#b91c1c"}">${z.delta === 0 ? "0 (exact)" : z.delta}</td>
        </tr>`;
    }).join("");

    tbody.querySelectorAll(".row-check").forEach((cb) => {
      cb.addEventListener("change", () => {
        const id = Number(cb.dataset.id);
        if (cb.checked) selectedZones.add(id); else selectedZones.delete(id);
        updateBulkBar();
      });
    });
    updateBulkBar();
  }

  function updateBulkBar() {
    const bar = $("bulkBar");
    $("bulkCount").textContent = selectedZones.size;
    bar.hidden = selectedZones.size === 0;
  }

  // ==================== WINDOW STRIP & ALERT TIMELINE ====================
  function renderTimeline() {
    const d = currentData();
    $("windowStrip").innerHTML = d.windows.map((w, idx) => {
      const dots = w.dots.map((c) => `<span class="win-dot" style="background:${c}"></span>`).join("");
      return `
        <button class="win-tile ${idx === activeWindowIdx ? "active" : ""}" data-widx="${idx}">
          <span class="win-day">${w.slot}</span>
          <span class="win-num">${w.time}</span>
          <span class="win-dots">${dots}</span>
        </button>`;
    }).join("");

    $("windowStrip").querySelectorAll(".win-tile").forEach((btn) => {
      btn.addEventListener("click", () => {
        activeWindowIdx = Number(btn.dataset.widx);
        renderTimeline();
        showToast(`Switched to Window ${d.windows[activeWindowIdx].time} EST`);
      });
    });

    const stMap = {
      live: { cls: "st-live", html: `<span class="pulse-dot"></span>` },
      ok:   { cls: "st-ok",   html: "" },
      info: { cls: "st-info", html: "" },
      done: { cls: "st-done", html: "" },
    };

    $("timelineFeed").innerHTML = d.timeline.map((ev) => {
      const st = stMap[ev.status] || stMap.info;
      return `
        <div class="tl-row">
          <div class="tl-time">${ev.time}<br/>${ev.end}</div>
          <div class="tl-card ${ev.status === "live" ? "live" : ev.status === "done" ? "done" : ""}">
            <div class="tl-head">
              <span class="tl-title">${ev.title}</span>
              <span class="status-pill ${st.cls}">${st.html}${ev.statusText}</span>
            </div>
            <div class="tl-sub">${ev.sub}</div>
            <div class="tl-foot">
              <span class="mono" style="font-size:10.5px;color:#8c95a6">Kafka · V2</span>
              <span class="role-chip ${ev.roleCls}">${ev.role}</span>
            </div>
          </div>
        </div>`;
    }).join("");
  }

  // ==================== LIVE API SYNC ====================
  async function syncLiveApi() {
    try {
      const res = await fetch("/api/dashboard/overview", { headers: { Accept: "application/json" } });
      if (!res.ok) throw new Error("not ok");
      const data = await res.json();
      liveApiAvailable = true;
      $("connectionMode").textContent = "connected · :8080";
      if (data.latest_summary && data.latest_summary.replay_id) {
        const s = data.latest_summary;
        const g = (s.last_window && s.last_window.global) || {};
        const key = s.replay_id;
        if (!DATASETS[key]) {
          const baseClone = JSON.parse(JSON.stringify(DATASETS["tlc-20261224-133839-f9301031"]));
          baseClone.label = `${key} (Live Run)`;
          DATASETS[key] = baseClone;
          const opt = document.createElement("option");
          opt.value = key;
          opt.textContent = baseClone.label;
          $("replaySelect").prepend(opt);
        }
        const liveDs = DATASETS[key];
        liveDs.subtitle = `Live Run · Reconcile: ${s.last_window?.reconciliation_status || "running"}`;
        if (g.stream_request_count != null) liveDs.kpis.requests = g.stream_request_count;
        if (g.stream_pickup_trip_count != null) liveDs.kpis.pickups = g.stream_pickup_trip_count;
        if (g.stream_completed_trip_count != null) liveDs.kpis.completed = g.stream_completed_trip_count;
        currentKey = key;
        $("replaySelect").value = key;
      }
      if (data.simulation && data.simulation.status) {
        const cur = currentData();
        cur.clock.status = data.simulation.status;
        if (data.simulation.speed) cur.clock.speed = `${data.simulation.speed}x`;
        const ts = data.simulation.now || data.simulation.simulation_at;
        if (ts) cur.clock.at = ts.slice(0, 16).replace("T", " ");
      }
      renderAll();
    } catch {
      liveApiAvailable = false;
      $("connectionMode").textContent = "snapshot · offline";
    }
  }

  function renderAll() {
    renderHeaderAndKpis();
    renderChart();
    renderBreakdown();
    renderTable();
    renderTimeline();
  }

  // ==================== EVENT BINDINGS ====================
  function bindEvents() {
    $("toggleSidebarBtn").addEventListener("click", () => {
      document.querySelector(".app-shell").classList.toggle("collapsed");
    });

    $("dismissPromo").addEventListener("click", () => {
      $("simCard").style.display = "none";
    });

    $("replaySelect").addEventListener("change", (e) => {
      currentKey = e.target.value;
      activeHighlightIdx = currentData().trends.highlightIdx;
      activeWindowIdx = 0;
      selectedZones.clear();
      renderAll();
      showToast(`Loaded dataset: ${currentData().label}`);
    });

    $("boroughSelect").addEventListener("change", (e) => {
      currentBorough = e.target.value;
      renderTable();
    });

    $("globalSearch").addEventListener("input", (e) => {
      searchQuery = e.target.value.trim().toLowerCase();
      renderTable();
    });

    document.addEventListener("keydown", (e) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        $("globalSearch").focus();
      }
    });

    document.querySelectorAll(".nav-item[data-view]").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".nav-item[data-view]").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        const titles = {
          dashboard: "Dashboard",
          traffic: "Serving View · Rolling 60m",
          alerts: "Stream 1 · Baseline & Spike Alerts",
          reconcile: "Batch–Stream Reconciliation",
          matching: "Stream 3 · In-Memory H3 RAM (500m)",
          batches: "Batch 15m · Publication Barrier",
          storage: "Warehouse · OLTP 3A & OLAP 3B",
        };
        $("pageTitle").textContent = titles[btn.dataset.view] || "Dashboard";
        if (btn.dataset.view === "alerts") { currentFilter = "alert"; renderTable(); }
        else if (btn.dataset.view === "reconcile") { currentFilter = "all"; renderTable(); }
      });
    });

    $("seriesToggles").querySelectorAll(".series-pill").forEach((pill) => {
      pill.addEventListener("click", () => {
        const key = pill.dataset.series;
        if (activeSeries.has(key) && activeSeries.size > 1) {
          activeSeries.delete(key);
          pill.classList.remove("active");
        } else {
          activeSeries.add(key);
          pill.classList.add("active");
        }
        renderChart();
      });
    });

    $("chartWindowTabs").querySelectorAll(".seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        $("chartWindowTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        showToast(`Chart granularity: ${btn.textContent}`);
      });
    });

    $("breakdownTabs").querySelectorAll(".seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        $("breakdownTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        currentBreakdown = btn.dataset.bmode;
        renderBreakdown();
      });
    });

    $("tableFilterTabs").querySelectorAll(".seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        $("tableFilterTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        currentFilter = btn.dataset.filter;
        renderTable();
      });
    });

    $("selectAllRows").addEventListener("change", (e) => {
      selectedZones.clear();
      if (e.target.checked) filteredZones().forEach((z) => selectedZones.add(z.id));
      renderTable();
    });

    $("bulkClearBtn").addEventListener("click", () => {
      selectedZones.clear();
      $("selectAllRows").checked = false;
      renderTable();
    });

    const exportJson = (payload, filename) => {
      const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = filename;
      a.click();
      URL.revokeObjectURL(url);
      showToast(`Exported ${filename}`);
    };

    $("exportBtn").addEventListener("click", () => exportJson(currentData(), `${currentKey}-dashboard.json`));
    $("bulkExportBtn").addEventListener("click", () => {
      const subset = currentData().zones.filter((z) => selectedZones.has(z.id));
      exportJson(subset, `${currentKey}-zones-selected.json`);
    });

    $("viewAllZonesBtn").addEventListener("click", () => {
      currentFilter = "all";
      currentBorough = "ALL";
      $("boroughSelect").value = "ALL";
      $("tableFilterTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.filter === "all"));
      renderTable();
    });

    $("prevWinBtn").addEventListener("click", () => {
      activeWindowIdx = Math.max(0, activeWindowIdx - 1);
      renderTimeline();
    });
    $("nextWinBtn").addEventListener("click", () => {
      activeWindowIdx = Math.min(currentData().windows.length - 1, activeWindowIdx + 1);
      renderTimeline();
    });

    // Modal controls
    const openModal = () => { $("simModal").hidden = false; };
    const closeModal = () => { $("simModal").hidden = true; };
    $("openModalBtn").addEventListener("click", openModal);
    $("simActionBtn").addEventListener("click", openModal);
    $("quickAddAlertBtn").addEventListener("click", openModal);
    $("closeModalBtn").addEventListener("click", closeModal);
    $("cancelModalBtn").addEventListener("click", closeModal);
    $("simModal").addEventListener("click", (e) => { if (e.target === $("simModal")) closeModal(); });

    let chosenScenario = "spike";
    $("scenarioChoices").querySelectorAll(".choice-pill").forEach((p) => {
      p.addEventListener("click", () => {
        $("scenarioChoices").querySelectorAll(".choice-pill").forEach((x) => x.classList.remove("active"));
        p.classList.add("active");
        chosenScenario = p.dataset.scenario;
      });
    });

    $("clockCommands").querySelectorAll(".choice-pill").forEach((p) => {
      p.addEventListener("click", async () => {
        const cmd = p.dataset.cmd;
        const action = cmd === "speed20" ? "speed" : cmd;
        const body = cmd === "speed20" ? JSON.stringify({ speed: 20 }) : null;
        if (!liveApiAvailable) {
          currentData().clock.status = action.toUpperCase();
          renderHeaderAndKpis();
          showToast(`Demo clock -> ${action.toUpperCase()} (offline preview)`);
          return;
        }
        try {
          const r = await fetch(`/simulation/${action}`, {
            method: "POST",
            headers: body ? { "Content-Type": "application/json" } : {},
            body,
          });
          const j = await r.json();
          showToast(r.ok ? `Simulation ${action}: ${j.status || "OK"}` : `API: ${j.error?.message || r.status}`);
          syncLiveApi();
        } catch {
          showToast("Simulation API unreachable");
        }
      });
    });

    $("applySimBtn").addEventListener("click", () => {
      const zoneId = Number($("modalZoneInput").value);
      const d = currentData();
      const target = d.zones.find((z) => z.id === zoneId) || d.zones[0];
      if (chosenScenario === "spike") {
        d.kpis.requests += 6;
        target.req += 6;
        target.stage = "SPIKE";
        d.trends.requests[activeHighlightIdx] += 6;
        d.timeline.unshift({
          time: "08:08:15", end: "08:08:30",
          title: `Spike 15s · Zone ${target.id}`,
          sub: `${target.name} · +6 burst requests (simulated)`,
          status: "live", statusText: "Live now", role: "STREAM S1", roleCls: "role-s1",
        });
      } else if (chosenScenario === "shared") {
        d.kpis.pickups += 1;
        d.kpis.completed += 1;
        d.timeline.unshift({
          time: "08:09:00", end: "08:12:00",
          title: `H3 Shared Match · Zone ${target.id}`,
          sub: `2 passengers matched <= 500m on RAM · 0 PostGIS`,
          status: "info", statusText: "H3 RAM", role: "H3 RAM", roleCls: "role-h3",
        });
      } else {
        target.stage = "BASELINE";
        d.timeline.unshift({
          time: "08:10:00", end: "08:10:00",
          title: `Baseline Crossing · Zone ${target.id}`,
          sub: `${target.name} crossed B1 threshold (${target.req} > ${target.base})`,
          status: "ok", statusText: "Confirmed", role: "STREAM S1", roleCls: "role-s1",
        });
      }
      renderAll();
      closeModal();
      showToast(`Applied ${chosenScenario} event on Zone #${target.id}`);
    });

    $("refreshBtn").addEventListener("click", () => {
      syncLiveApi();
      showToast("Synced with NYC Taxi V2 API");
    });

    $("bellBtn").addEventListener("click", () => {
      currentFilter = "alert";
      $("tableFilterTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.filter === "alert"));
      renderTable();
      showToast("Filtered to active S1 alerting zones");
    });
  }

  bindEvents();
  renderAll();
  syncLiveApi();
})();
