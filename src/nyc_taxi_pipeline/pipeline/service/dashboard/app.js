/* Interactive NYC Taxi Pipeline V2 Dashboard — Live Read API + Offline Fixture Preview */
(() => {
  "use strict";

  // ==================== SAFE FORMATTING & TIMEZONE HELPERS ====================
  const NY_TZ = "America/New_York";

  function escapeHtml(value) {
    return String(value ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function fmtInt(value) {
    if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
    return Number(value).toLocaleString();
  }

  function fmtFloat(value, digits = 1) {
    if (value === null || value === undefined || Number.isNaN(Number(value))) return "N/A";
    return Number(value).toFixed(digits);
  }

  function formatNY(iso, kind = "datetime") {
    if (!iso) return "—";
    const dt = new Date(iso);
    if (Number.isNaN(dt.getTime())) return String(iso);
    try {
      if (kind === "hm") {
        return new Intl.DateTimeFormat("en-GB", {
          timeZone: NY_TZ,
          hour: "2-digit",
          minute: "2-digit",
          hour12: false,
        }).format(dt);
      }
      if (kind === "hms") {
        return new Intl.DateTimeFormat("en-GB", {
          timeZone: NY_TZ,
          hour: "2-digit",
          minute: "2-digit",
          second: "2-digit",
          hour12: false,
        }).format(dt);
      }
      if (kind === "date") {
        return new Intl.DateTimeFormat("en-US", {
          timeZone: NY_TZ,
          month: "short",
          day: "numeric",
          year: "numeric",
        }).format(dt);
      }
      const parts = new Intl.DateTimeFormat("en-CA", {
        timeZone: NY_TZ,
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
        timeZoneName: "short",
      }).formatToParts(dt);
      const get = (t) => parts.find((p) => p.type === t)?.value || "";
      return `${get("year")}-${get("month")}-${get("day")} ${get("hour")}:${get("minute")} ${get("timeZoneName")}`.trim();
    } catch {
      return String(iso).slice(0, 16).replace("T", " ");
    }
  }

  const ZONE_PALETTE = [
    { color: "#ede9fe", ink: "#6d28d9" },
    { color: "#dcfce7", ink: "#047857" },
    { color: "#fef3c7", ink: "#b45309" },
    { color: "#e0f2fe", ink: "#0369a1" },
    { color: "#f3f4f6", ink: "#4b5563" },
  ];

  function zoneColor(zoneId) {
    return ZONE_PALETTE[Math.abs(Number(zoneId) || 0) % ZONE_PALETTE.length];
  }

  // ==================== OFFLINE SNAPSHOT & FIXTURE DATASETS ====================
  const DATASETS = {
    "tlc-20261224-133839-f9301031": {
      isLive: false,
      replayId: "tlc-20261224-133839-f9301031",
      scopeId: "tlc-20261224-133839-f9301031",
      label: "Snapshot: tlc-20261224 (08:00–08:15)",
      subtitle: "Recorded V2 E2E Run · Window 08:00–08:15 EST · 0 Restarts (Top 8 sample zones)",
      clock: { status: "STOPPED", at: "2025-01-20 08:15 EST", speed: "20x" },
      kpis: {
        requests: 484, requestsDelta: "↑ 12.4%", requestsTone: "delta-green", requestsCompare: "15m global (snapshot)",
        pickups: 238, pickupsDelta: "partial · 15m", pickupsTone: "delta-green", pickupsCompare: "Serving View 60m",
        completed: 41, completedDelta: "0 delta", completedTone: "delta-green", completedCompare: "15m global total",
        reconcileRate: "100.0%", reconcileBadge: "EXACT MATCH", reconcileTone: "delta-green", batchTime: "Batch 64.3s",
      },
      trendsByRange: {
        "15m": {
          caption: "EVENTS / 2-MIN BUCKET · WINDOW 08:00–08:15 EST",
          labels: ["08:00", "08:02", "08:04", "08:06", "08:08", "08:10", "08:12", "08:14"],
          requests: [38, 54, 62, 74, 86, 68, 56, 46],
          pickups:  [14, 24, 30, 34, 42, 36, 32, 26],
          baseline: [44, 46, 48, 50, 52, 50, 48, 45],
          dropoffs: [0,  2,  4,  7,  9,  8,  6,  5],
          completed:[0,  2,  4,  7,  9,  8,  6,  5],
          highlightIdx: 4,
        },
        "60m": {
          caption: "ROLLING 60M HORIZON · 15M AGGREGATES",
          labels: ["07:15", "07:30", "07:45", "08:00"],
          requests: [0, 0, 0, 484],
          pickups:  [0, 0, 0, 238],
          baseline: [null, null, null, 383],
          dropoffs: [0, 0, 0, 41],
          completed:[0, 0, 0, 41],
          highlightIdx: 3,
        },
        "batch": {
          caption: "PUBLISHED BATCH 15M WINDOWS · GLOBAL COUNTS",
          labels: ["08:00–08:15"],
          requests: [484],
          pickups:  [238],
          baseline: [383],
          dropoffs: [41],
          completed:[41],
          highlightIdx: 0,
        },
      },
      breakdowns: {
        requests: [
          { name: "Solo Active",  count: 198, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Waiting H3",   count: 128, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Awaiting Ext", count: 117, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Completed",    count: 41,  cls: "seg-hatched",  swatch: "#111115" },
        ],
        trips: [
          { name: "Solo Active",      count: 198, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Solo Completed",   count: 41,  cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Shared Active",    count: 0,   cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Shared Completed", count: 0,   cls: "seg-hatched",  swatch: "#111115" },
        ],
        recon: [
          { name: "Equal Zones",    count: 8, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Pending Zones",  count: 0, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Mismatch Zones", count: 0, cls: "seg-hatched",  swatch: "#111115" },
        ],
      },
      zones: [
        { id: 161, name: "Midtown Center", borough: "Manhattan", req: 64, batchReq: 64, pickups60m: 38, base: 48.5, stage: "BASELINE", reconStatus: "equal", comp: 82, delta: 0, color: "#ede9fe", ink: "#6d28d9" },
        { id: 236, name: "Upper East Side North", borough: "Manhattan", req: 58, batchReq: 58, pickups60m: 32, base: 51.0, stage: "EQUAL", reconStatus: "equal", comp: 76, delta: 0, color: "#dcfce7", ink: "#047857" },
        { id: 237, name: "Upper East Side South", borough: "Manhattan", req: 52, batchReq: 52, pickups60m: 29, base: 44.0, stage: "SPIKE", reconStatus: "equal", comp: 71, delta: 0, color: "#fef3c7", ink: "#b45309" },
        { id: 162, name: "Midtown East", borough: "Manhattan", req: 49, batchReq: 49, pickups60m: 27, base: 46.0, stage: "EQUAL", reconStatus: "equal", comp: 68, delta: 0, color: "#e0f2fe", ink: "#0369a1" },
        { id: 230, name: "Times Sq/Theatre District", borough: "Manhattan", req: 44, batchReq: 44, pickups60m: 25, base: 39.2, stage: "EQUAL", reconStatus: "equal", comp: 65, delta: 0, color: "#ede9fe", ink: "#6d28d9" },
        { id: 138, name: "LaGuardia Airport", borough: "Queens", req: 37, batchReq: 37, pickups60m: 21, base: 34.0, stage: "EQUAL", reconStatus: "equal", comp: 59, delta: 0, color: "#dcfce7", ink: "#047857" },
        { id: 186, name: "Penn Station/Madison Sq", borough: "Manhattan", req: 35, batchReq: 35, pickups60m: 19, base: 33.5, stage: "EQUAL", reconStatus: "equal", comp: 62, delta: 0, color: "#e0f2fe", ink: "#0369a1" },
        { id: 181, name: "Park Slope", borough: "Brooklyn", req: 0, batchReq: 0, pickups60m: 0, base: 2.0, stage: "ZERO", reconStatus: "equal", comp: null, delta: 0, color: "#f3f4f6", ink: "#4b5563" },
      ],
      windows: [
        { slot: "W1", time: "08:00", windowStartIso: "2025-01-20T13:00:00+00:00", label: "08:00–08:15 EST · Jan 20, 2025", dots: ["#7c3aed", "#10b981", "#f59e0b"] },
      ],
      timeline: [
        { winIdx: 0, time: "08:01:15", end: "08:01:30", title: "Spike 15s · Zone 237", sub: "Spark S1 · R=14 > 2×6 · ratio 2.3x", status: "live", statusText: "Alert", role: "STREAM S1", roleCls: "role-s1" },
        { winIdx: 0, time: "08:06:12", end: "08:06:12", title: "Baseline Crossing · Zone 161", sub: "Midtown Center · 64 req > B1 48.5", status: "ok", statusText: "Confirmed", role: "STREAM S1", roleCls: "role-s1" },
        { winIdx: 0, time: "08:14:40", end: "08:15:00", title: "Serving View 60m Updated", sub: "238 rolling pickups · 0 DB queue", status: "info", statusText: "Active 60m", role: "STREAM S2", roleCls: "role-s2" },
        { winIdx: 0, time: "08:15:00", end: "08:16:04", title: "Batch 15m Publication Barrier", sub: "B1+B2+B3 published in 64.3s · exact_match", status: "done", statusText: "Done", role: "BATCH 15M", roleCls: "role-batch" },
      ],
      raw: {
        batchRuns: [{ batch_version: "tlc-20261224-w1", cutoff: "2025-01-20T13:15:00+00:00", publication_status: "published", b1_status: "staged", b2_status: "insufficient_data", b3_status: "staged", seconds: 64.27, coverage: { status: "confirmed" } }],
        globalRecon: { batch_request_count: 484, stream_request_count: 484, delta_request_count: 0, batch_pickup_trip_count: 238, stream_pickup_trip_count: 238, delta_pickup_trip_count: 0, batch_dropoff_request_count: 41, stream_dropoff_request_count: 41, delta_dropoff_request_count: 0, batch_completed_trip_count: 41, stream_completed_trip_count: 41, delta_completed_trip_count: 0, batch_shared_trip_count: 0, stream_shared_trip_count: 0, delta_shared_trip_count: 0, reconciliation_status: "equal", reconciliation_reason: "exact_match" },
        oltp: { requests: [{ status: "solo", total: 198 }, { status: "waiting", total: 128 }, { status: "awaiting_extension", total: 117 }, { status: "completed", total: 41 }], trips: [{ trip_mode: "solo", status: "active", total: 198 }, { trip_mode: "solo", status: "completed", total: 41 }], proposals: [], backlog: { state_outbox: 0, pickups: 0 } },
      },
    },

    "case-01": {
      isLive: false,
      replayId: "case-01",
      scopeId: "case-01",
      label: "Fixture: case-01 (Baseline+Spike)",
      subtitle: "15m Boundary Fixture · B1=3.0 · Spike ratio 3.0x · H3 100m vs 520m",
      clock: { status: "READY", at: "2025-01-20 08:15 EST", speed: "20x" },
      kpis: {
        requests: 9, requestsDelta: "↑ 200.0%", requestsTone: "delta-green", requestsCompare: "vs B1 = 3.0",
        pickups: 2, pickupsDelta: "1 shared + 1 solo", pickupsTone: "delta-green", pickupsCompare: "Serving View 60m",
        completed: 2, completedDelta: "0 delta", completedTone: "delta-green", completedCompare: "15m global total",
        reconcileRate: "100.0%", reconcileBadge: "EXACT MATCH", reconcileTone: "delta-green", batchTime: "Window 08:00",
      },
      trendsByRange: {
        "15m": {
          caption: "EVENTS / 2-MIN BUCKET · UNIFORM TIME SCALE",
          labels: ["08:00", "08:02", "08:04", "08:06", "08:08", "08:10", "08:12", "08:14"],
          requests: [8, 1, 0, 0, 0, 0, 0, 0],
          pickups:  [2, 0, 0, 0, 0, 0, 0, 0],
          baseline: [3, 3, 3, 3, 3, 3, 3, 3],
          dropoffs: [0, 1, 2, 0, 0, 0, 0, 0],
          completed:[0, 0, 2, 0, 0, 0, 0, 0],
          highlightIdx: 0,
        },
        "60m": {
          caption: "ROLLING 60M · WINDOW 08:00 & 08:15 BOUNDARY",
          labels: ["07:30", "07:45", "08:00", "08:15"],
          requests: [0, 0, 9, 1],
          pickups:  [0, 0, 2, 0],
          baseline: [null, null, 3, 3],
          dropoffs: [0, 0, 3, 0],
          completed:[0, 0, 2, 0],
          highlightIdx: 2,
        },
        "batch": {
          caption: "BATCH 15M WINDOWS · HALF-OPEN [08:00, 08:15)",
          labels: ["08:00–08:15", "08:15–08:30"],
          requests: [9, 1],
          pickups:  [2, 0],
          baseline: [3, 3],
          dropoffs: [3, 0],
          completed:[2, 0],
          highlightIdx: 0,
        },
      },
      breakdowns: {
        requests: [
          { name: "Shared (H3 <=500m)", count: 2, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Solo (>500m)",       count: 1, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Non-eligible",       count: 6, cls: "seg-amber",    swatch: "#f59e0b" },
        ],
        trips: [
          { name: "Shared Completed", count: 1, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Solo Completed",   count: 1, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Active Trips",     count: 0, cls: "seg-amber",    swatch: "#f59e0b" },
        ],
        recon: [
          { name: "Equal Zones",    count: 1, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Pending Zones",  count: 0, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Mismatch Zones", count: 0, cls: "seg-hatched",  swatch: "#111115" },
        ],
      },
      zones: [
        { id: 161, name: "Midtown Center", borough: "Manhattan", req: 9, batchReq: 9, pickups60m: 2, base: 3.0, stage: "SPIKE", reconStatus: "equal", comp: 100, delta: 0, color: "#fef3c7", ink: "#b45309" },
      ],
      windows: [
        { slot: "W1", time: "08:00", windowStartIso: "2025-01-20T13:00:00+00:00", label: "08:00–08:15 EST · Jan 20, 2025", dots: ["#ef4444", "#7c3aed", "#10b981"] },
        { slot: "W2", time: "08:15", windowStartIso: "2025-01-20T13:15:00+00:00", label: "08:15–08:30 EST · Jan 20, 2025", dots: ["#06b6d4"] },
      ],
      timeline: [
        { winIdx: 0, time: "08:01:15", end: "08:01:30", title: "Spike 15s · Zone 161", sub: "R=6 > 2×2 & > 5 · ratio=3.0 (after r9 grace)", status: "live", statusText: "Alert", role: "STREAM S1", roleCls: "role-s1" },
        { winIdx: 0, time: "08:01:18", end: "08:01:18", title: "Baseline Crossing · Zone 161", sub: "Triggered at r4 (prev 3 <= 3.0 < 4)", status: "ok", statusText: "Confirmed", role: "STREAM S1", roleCls: "role-s1" },
        { winIdx: 0, time: "08:01:12", end: "08:04:12", title: "H3 Shared Match (r1 + r2)", sub: "100m <= 500m · r3 (520m) routed solo", status: "info", statusText: "0 PostGIS", role: "H3 RAM", roleCls: "role-h3" },
        { winIdx: 1, time: "08:15:00", end: "08:15:00", title: "Half-Open Boundary [08:00, 08:15)", sub: "r10 at 08:15:00 isolated to Window W2", status: "done", statusText: "Isolated", role: "BATCH 15M", roleCls: "role-batch" },
      ],
      raw: {
        batchRuns: [{ batch_version: "case-01-w1", cutoff: "2025-01-20T13:15:00+00:00", publication_status: "published", b1_status: "staged", b2_status: "insufficient_data", b3_status: "staged", seconds: 4.1, coverage: { status: "confirmed" } }],
        globalRecon: { batch_request_count: 9, stream_request_count: 9, delta_request_count: 0, batch_pickup_trip_count: 2, stream_pickup_trip_count: 2, delta_pickup_trip_count: 0, batch_dropoff_request_count: 3, stream_dropoff_request_count: 3, delta_dropoff_request_count: 0, batch_completed_trip_count: 2, stream_completed_trip_count: 2, delta_completed_trip_count: 0, batch_shared_trip_count: 1, stream_shared_trip_count: 1, delta_shared_trip_count: 0, reconciliation_status: "equal", reconciliation_reason: "exact_match" },
        oltp: { requests: [{ status: "matched", total: 2 }, { status: "solo", total: 1 }, { status: "waiting", total: 6 }], trips: [{ trip_mode: "shared", status: "completed", total: 1 }, { trip_mode: "solo", status: "completed", total: 1 }], proposals: [{ status: "dispatched", total: 1 }], backlog: { state_outbox: 0, pickups: 0 } },
      },
    },

    "case-02": {
      isLive: false,
      replayId: "case-02",
      scopeId: "case-02",
      label: "Fixture: case-02 (W09 Edge Cases)",
      subtitle: "Adversarial Fixture · Out-of-order · Multi-zone Tie · Increase-from-zero",
      clock: { status: "READY", at: "2025-01-20 08:15 EST", speed: "20x" },
      kpis: {
        requests: 9, requestsDelta: "1 dup · 1 bad", requestsTone: "delta-amber", requestsCompare: "9 accepted reqs",
        pickups: 1, pickupsDelta: "1 shared trip", pickupsTone: "delta-green", pickupsCompare: "Serving View 60m",
        completed: 1, completedDelta: "W09 global=1", completedTone: "delta-green", completedCompare: "2 tied dropoff zones",
        reconcileRate: "100.0%", reconcileBadge: "W09 EQUAL", reconcileTone: "delta-green", batchTime: "P01 Guarded",
      },
      trendsByRange: {
        "15m": {
          caption: "EVENTS / 2-MIN BUCKET · UNIFORM TIME SCALE",
          labels: ["08:00", "08:02", "08:04", "08:06", "08:08", "08:10", "08:12", "08:14"],
          requests: [2, 6, 1, 0, 0, 0, 0, 0],
          pickups:  [0, 1, 0, 0, 0, 0, 0, 0],
          baseline: [1, 1, 1, 1, 1, 1, 1, 1],
          dropoffs: [0, 0, 0, 2, 0, 0, 0, 0],
          completed:[0, 0, 0, 1, 0, 0, 0, 0],
          highlightIdx: 1,
        },
        "60m": {
          caption: "ROLLING 60M · W09 MULTI-ZONE TIE TEST",
          labels: ["07:30", "07:45", "08:00"],
          requests: [0, 0, 9],
          pickups:  [0, 0, 1],
          baseline: [null, null, 1],
          dropoffs: [0, 0, 2],
          completed:[0, 0, 1],
          highlightIdx: 2,
        },
        "batch": {
          caption: "BATCH 15M WINDOWS · P01 LATE-AFTER-FINAL GUARDED",
          labels: ["08:00–08:15"],
          requests: [9],
          pickups:  [1],
          baseline: [1],
          dropoffs: [2],
          completed:[1],
          highlightIdx: 0,
        },
      },
      breakdowns: {
        requests: [
          { name: "Accepted Events",  count: 13, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Duplicate ID",     count: 1,  cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Malformed JSON",   count: 1,  cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Late After Final", count: 1,  cls: "seg-hatched",  swatch: "#111115" },
        ],
        trips: [
          { name: "Shared Completed", count: 1, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Solo Completed",   count: 0, cls: "seg-violet",   swatch: "#7c3aed" },
          { name: "Active Trips",     count: 0, cls: "seg-amber",    swatch: "#f59e0b" },
        ],
        recon: [
          { name: "Equal Zones",    count: 3, cls: "seg-lavender", swatch: "#dcd3fe" },
          { name: "Pending Zones",  count: 0, cls: "seg-amber",    swatch: "#f59e0b" },
          { name: "Mismatch Zones", count: 0, cls: "seg-hatched",  swatch: "#111115" },
        ],
      },
      zones: [
        { id: 230, name: "Times Sq/Theatre District", borough: "Manhattan", req: 7, batchReq: 7, pickups60m: 0, base: 0.0, stage: "SPIKE", reconStatus: "equal", comp: 100, delta: 0, color: "#fef3c7", ink: "#b45309" },
        { id: 161, name: "Midtown Center", borough: "Manhattan", req: 2, batchReq: 2, pickups60m: 1, base: 1.0, stage: "BASELINE", reconStatus: "equal", comp: 100, delta: 0, color: "#ede9fe", ink: "#6d28d9" },
        { id: 236, name: "Upper East Side North", borough: "Manhattan", req: 0, batchReq: 0, pickups60m: 0, base: 0.0, stage: "ZERO", reconStatus: "equal", comp: null, delta: 0, color: "#e0f2fe", ink: "#0369a1" },
      ],
      windows: [
        { slot: "W1", time: "08:00", windowStartIso: "2025-01-20T13:00:00+00:00", label: "08:00–08:15 EST · Jan 20, 2025", dots: ["#ef4444", "#f59e0b", "#10b981"] },
      ],
      timeline: [
        { winIdx: 0, time: "08:03:15", end: "08:03:30", title: "Spike From Zero · Zone 230", sub: "0 -> 6 req (> M=5) · ratio=NULL · increase_from_zero", status: "live", statusText: "Alert", role: "STREAM S1", roleCls: "role-s1" },
        { winIdx: 0, time: "08:06:00", end: "08:06:00", title: "Multi-Zone Tie Resolved (W09)", sub: "Early dropoffs + intruder rejected · Global=1", status: "ok", statusText: "Confirmed", role: "STREAM S2", roleCls: "role-s2" },
        { winIdx: 0, time: "08:12:00", end: "08:12:00", title: "Late Event Quarantined (P01)", sub: "c02-req-late-after-final -> late_after_final", status: "done", statusText: "Guarded", role: "ADMISSION", roleCls: "role-batch" },
      ],
      raw: {
        batchRuns: [{ batch_version: "case-02-w1", cutoff: "2025-01-20T13:15:00+00:00", publication_status: "published", b1_status: "staged", b2_status: "insufficient_data", b3_status: "staged", seconds: 3.8, coverage: { status: "confirmed" } }],
        globalRecon: { batch_request_count: 9, stream_request_count: 9, delta_request_count: 0, batch_pickup_trip_count: 1, stream_pickup_trip_count: 1, delta_pickup_trip_count: 0, batch_dropoff_request_count: 2, stream_dropoff_request_count: 2, delta_dropoff_request_count: 0, batch_completed_trip_count: 1, stream_completed_trip_count: 1, delta_completed_trip_count: 0, batch_shared_trip_count: 1, stream_shared_trip_count: 1, delta_shared_trip_count: 0, reconciliation_status: "equal", reconciliation_reason: "exact_match" },
        oltp: { requests: [{ status: "matched", total: 2 }, { status: "waiting", total: 7 }], trips: [{ trip_mode: "shared", status: "completed", total: 1 }], proposals: [{ status: "dispatched", total: 1 }], backlog: { state_outbox: 0, pickups: 0 } },
      },
    },
  };

  // ==================== STATE ====================
  let currentKey = "tlc-20261224-133839-f9301031";
  let userPinnedDataset = false;
  let currentView = "dashboard";
  let currentChartRange = "15m";
  let currentBreakdown = "requests";
  let currentFilter = "all";
  let currentBorough = "ALL";
  let searchQuery = "";
  let selectedZones = new Set();
  let activeSeries = new Set(["requests", "pickups", "baseline", "dropoffs", "completed"]);
  let activeHighlightIdx = 0;
  let pinnedHighlightIdx = null;
  let activeWindowIdx = 0;
  let selectedWindowStartIso = null;
  let liveApiAvailable = false;
  let livePollTimer = null;
  let lastModalTrigger = null;
  let chartGeometry = null;

  const SERIES_META = [
    { key: "requests",  label: "Requests (S1)", color: "#7c3aed" },
    { key: "pickups",   label: "Pickups (S2)",  color: "#06b6d4" },
    { key: "baseline",  label: "Baseline (B1)", color: "#10b981" },
    { key: "dropoffs",  label: "Dropoffs",      color: "#f59e0b" },
    { key: "completed", label: "Completed",     color: "#111115" },
  ];

  const VIEW_TITLES = {
    dashboard: "Dashboard",
    traffic: "Serving View · Rolling 60m",
    alerts: "Stream 1 · Baseline & Spike Alerts",
    reconcile: "Batch–Stream Reconciliation",
    matching: "Stream 3 · In-Memory H3 RAM (500m)",
    batches: "Batch 15m · Publication Barrier",
    storage: "Warehouse · OLTP 3A & OLAP 3B",
  };

  const $ = (id) => document.getElementById(id);

  function showToast(message) {
    const t = $("toast");
    t.textContent = message;
    t.hidden = false;
    clearTimeout(showToast._timer);
    showToast._timer = setTimeout(() => { t.hidden = true; }, 3200);
  }

  function currentData() {
    return DATASETS[currentKey] || DATASETS["tlc-20261224-133839-f9301031"];
  }

  function currentTrends() {
    const d = currentData();
    return (d.trendsByRange && d.trendsByRange[currentChartRange]) || d.trendsByRange["15m"];
  }

  // ==================== LIVE API PAYLOAD -> DASHBOARD DATASET ====================
  function buildLiveDataset(payload) {
    const live = payload.live || {};
    const sim = payload.simulation || null;
    const summary = payload.latest_summary || null;
    const replayId = live.replay_id || (sim && sim.replay_id) || "live-session";
    const scopeId = live.scope_id || replayId;
    const recon = live.reconciliation || null;
    const globalR = (recon && recon.global) || {};
    const reconRows = (recon && Array.isArray(recon.rows)) ? recon.rows : [];
    const traffic = live.traffic || null;
    const trafficZones = (traffic && Array.isArray(traffic.zones)) ? traffic.zones : [];
    const alerts = Array.isArray(live.alerts) ? live.alerts : [];
    const batchRuns = Array.isArray(live.batch_runs) ? live.batch_runs : [];
    const minutes60 = Array.isArray(live.minutes_60m) ? live.minutes_60m : [];
    const baselines = live.baselines || {};
    const oltp = live.oltp || (summary ? { requests: summary.requests, trips: summary.trips, proposals: [], backlog: summary.backlog } : null);

    // Map alerts by zone_id
    const spikeZones = new Set();
    const baselineZones = new Set();
    alerts.forEach((a) => {
      const zid = Number(a.zone_id);
      const kind = String(a.alert_type || a.type || "").toLowerCase();
      if (kind.includes("spike")) spikeZones.add(zid);
      else if (kind.includes("baseline")) baselineZones.add(zid);
    });

    // Map 60m traffic by zone_id
    const trafficByZone = new Map();
    trafficZones.forEach((tz) => trafficByZone.set(Number(tz.zone_id), tz));

    // KPI 1: 15m Requests + Baseline Sum
    const req15 = globalR.stream_request_count ?? (reconRows.length ? reconRows.reduce((s, r) => s + (Number(r.stream_request_count) || 0), 0) : null);
    let baselineSum = 0;
    let hasAnyBaseline = false;
    Object.values(baselines).forEach((b) => {
      if (b && b.all_days != null) {
        baselineSum += Number(b.all_days);
        hasAnyBaseline = true;
      }
    });
    let requestsDelta = "No B1";
    let requestsTone = "delta-amber";
    if (req15 != null && hasAnyBaseline) {
      if (baselineSum === 0) {
        requestsDelta = req15 > 0 ? "from 0" : "0 vs 0";
        requestsTone = req15 > 0 ? "delta-green" : "delta-amber";
      } else {
        const pct = ((req15 - baselineSum) / baselineSum) * 100;
        requestsDelta = `${pct >= 0 ? "↑" : "↓"} ${Math.abs(pct).toFixed(1)}%`;
        requestsTone = pct >= 0 ? "delta-green" : "delta-amber";
      }
    } else if (req15 === null) {
      requestsDelta = "pending";
    }

    // KPI 2: REAL Rolling 60m Pickups from Serving View /traffic (never substitute 15m!)
    let pickups60 = null;
    let pickupsDelta = "unavailable";
    let pickupsTone = "delta-amber";
    if (traffic && trafficZones.length) {
      const nonNull = trafficZones.filter((z) => z.pickup_trip_count_60m != null);
      if (nonNull.length) {
        pickups60 = nonNull.reduce((s, z) => s + Number(z.pickup_trip_count_60m), 0);
        const allComplete = nonNull.every((z) => z.coverage === "complete");
        const prov = nonNull.reduce((s, z) => s + (Number(z.provisional_current_minute) || 0), 0);
        pickupsDelta = allComplete ? "complete 60m" : `partial · ${nonNull.length}z${prov ? ` (+${prov})` : ""}`;
        pickupsTone = allComplete ? "delta-green" : "delta-amber";
      } else {
        pickupsDelta = "0 zones active";
      }
    } else if (traffic) {
      pickups60 = 0;
      pickupsDelta = "no pickups yet";
    }

    // KPI 3: Completed Trips (15m global)
    const comp15 = globalR.stream_completed_trip_count ?? null;
    const compDeltaVal = globalR.delta_completed_trip_count ?? null;
    let completedDelta = "pending";
    let completedTone = "delta-amber";
    if (compDeltaVal === 0 && globalR.reconciliation_status === "equal") {
      completedDelta = "0 delta";
      completedTone = "delta-green";
    } else if (compDeltaVal != null && compDeltaVal !== 0) {
      completedDelta = `${compDeltaVal > 0 ? "+" : ""}${compDeltaVal} delta`;
      completedTone = "delta-red";
    }

    // KPI 4: Reconciliation Status & Latest Batch Duration
    const rStatus = (recon && recon.reconciliation_status) || globalR.reconciliation_status || "pending";
    const equalCount = reconRows.filter((r) => r.reconciliation_status === "equal").length;
    const mismatchCount = reconRows.filter((r) => r.reconciliation_status === "mismatch").length;
    const pendingCount = reconRows.filter((r) => r.reconciliation_status === "pending").length;
    let reconcileRate = "—";
    if (reconRows.length && (equalCount + mismatchCount) > 0) {
      reconcileRate = `${((equalCount / (equalCount + mismatchCount)) * 100).toFixed(1)}%`;
    } else if (rStatus === "equal") {
      reconcileRate = "100.0%";
    }
    const reconcileBadge = rStatus === "equal" ? "EXACT MATCH" : rStatus === "mismatch" ? "MISMATCH" : "PENDING";
    const reconcileTone = rStatus === "equal" ? "delta-green" : rStatus === "mismatch" ? "delta-red" : "delta-amber";

    const latestWinWithBatch = [...(live.windows || [])].reverse().find((w) => w.publication_status === "published");
    const batchTime = latestWinWithBatch
      ? (latestWinWithBatch.seconds != null ? `Batch ${latestWinWithBatch.seconds}s` : `Published ${formatNY(latestWinWithBatch.window_end, "hm")}`)
      : "Awaiting batch";

    // Time-series: 15m, 60m, batch
    const selStartMs = live.selected_window_start ? new Date(live.selected_window_start).getTime() : null;
    const selEndMs = selStartMs != null ? selStartMs + 15 * 60 * 1000 : null;
    const mins15 = selStartMs != null
      ? minutes60.filter((m) => {
          const t = new Date(m.minute_start).getTime();
          return t >= selStartMs && t < selEndMs;
        })
      : minutes60.slice(-15);

    const perMinBaseline = hasAnyBaseline ? Number((baselineSum / 15).toFixed(2)) : null;

    const toTrendSeries = (rows, caption, baseVal, labelFn) => ({
      caption,
      labels: rows.map(labelFn),
      requests: rows.map((r) => Number(r.request_count || 0)),
      pickups: rows.map((r) => Number(r.pickup_trip_count || 0)),
      baseline: rows.map(() => baseVal),
      dropoffs: rows.map((r) => Number(r.dropoff_request_count || 0)),
      completed: rows.map((r) => Number(r.completed_trip_count || 0)),
      highlightIdx: Math.max(0, rows.length - 1),
    });

    const batchChartRows = batchRuns.map((run) => {
      const gc = run.global_counts || {};
      return {
        label: run.cutoff ? formatNY(run.cutoff, "hm") : String(run.batch_version || "run").slice(0, 8),
        request_count: gc.request_count ?? 0,
        pickup_trip_count: gc.pickup_trip_count ?? 0,
        dropoff_request_count: gc.dropoff_request_count ?? 0,
        completed_trip_count: gc.completed_trip_count ?? 0,
      };
    });

    const trendsByRange = {
      "15m": toTrendSeries(
        mins15,
        `EVENTS / MINUTE · WINDOW ${live.selected_window_start ? formatNY(live.selected_window_start, "hm") : "ACTIVE"} EST`,
        perMinBaseline,
        (r) => formatNY(r.minute_start, "hm"),
      ),
      "60m": toTrendSeries(
        minutes60,
        "ROLLING 60M · EVENTS / MINUTE (STREAM S2)",
        perMinBaseline,
        (r) => formatNY(r.minute_start, "hm"),
      ),
      "batch": {
        caption: "PUBLISHED BATCH 15M WINDOWS · GLOBAL COUNTS",
        labels: batchChartRows.map((r) => r.label),
        requests: batchChartRows.map((r) => Number(r.request_count || 0)),
        pickups: batchChartRows.map((r) => Number(r.pickup_trip_count || 0)),
        baseline: batchChartRows.map(() => (hasAnyBaseline ? Number(baselineSum.toFixed(1)) : null)),
        dropoffs: batchChartRows.map((r) => Number(r.dropoff_request_count || 0)),
        completed: batchChartRows.map((r) => Number(r.completed_trip_count || 0)),
        highlightIdx: Math.max(0, batchChartRows.length - 1),
      },
    };

    // Breakdowns (strictly mutually exclusive per tab)
    const segClasses = [
      { cls: "seg-lavender", swatch: "#dcd3fe" },
      { cls: "seg-violet", swatch: "#7c3aed" },
      { cls: "seg-amber", swatch: "#f59e0b" },
      { cls: "seg-hatched", swatch: "#111115" },
    ];
    const reqBreakdown = (oltp && Array.isArray(oltp.requests) && oltp.requests.length)
      ? oltp.requests.map((r, i) => ({
          name: String(r.status || "unknown").replace(/_/g, " "),
          count: Number(r.total || 0),
          ...segClasses[i % segClasses.length],
        }))
      : [];
    const tripBreakdown = (oltp && Array.isArray(oltp.trips) && oltp.trips.length)
      ? oltp.trips.map((r, i) => ({
          name: `${r.trip_mode || "trip"} · ${r.status || ""}`.trim(),
          count: Number(r.total || 0),
          ...segClasses[i % segClasses.length],
        }))
      : [];
    const reconBreakdown = [
      { name: "Equal Zones", count: equalCount, cls: "seg-lavender", swatch: "#dcd3fe" },
      { name: "Pending Zones", count: pendingCount, cls: "seg-amber", swatch: "#f59e0b" },
      { name: "Mismatch Zones", count: mismatchCount, cls: "seg-hatched", swatch: "#111115" },
    ];

    // Zones table (from Reconciliation, or fallback to Traffic 60m zones if reconciliation empty)
    let zones = [];
    if (reconRows.length) {
      zones = reconRows.map((r) => {
        const zid = Number(r.zone_id);
        const sReq = r.stream_request_count;
        const bReq = r.batch_request_count;
        const sPick = r.stream_pickup_trip_count;
        const sComp = r.stream_completed_trip_count;
        const baseObj = baselines[String(zid)];
        const baseVal = baseObj && baseObj.all_days != null ? Number(baseObj.all_days) : null;
        const tz = trafficByZone.get(zid);
        const rSt = r.reconciliation_status || "pending";
        let stage = "EQUAL";
        if (rSt === "mismatch") stage = "MISMATCH";
        else if (spikeZones.has(zid)) stage = "SPIKE";
        else if (baselineZones.has(zid)) stage = "BASELINE";
        else if (rSt === "pending") stage = "PENDING";
        else if (sReq === 0) stage = "ZERO";

        const compPct = (sPick != null && sPick > 0 && sComp != null)
          ? Math.min(100, Math.round((Number(sComp) / Number(sPick)) * 100))
          : null;
        const deltas = [
          r.delta_request_count,
          r.delta_pickup_trip_count,
          r.delta_dropoff_request_count,
          r.delta_completed_trip_count,
          r.delta_shared_trip_count,
        ];
        let delta = r.delta_request_count;
        if (rSt === "pending" || deltas.some((x) => x == null)) {
          delta = null;
        } else {
          const nonZero = deltas.find((x) => x !== 0);
          delta = nonZero !== undefined ? nonZero : 0;
        }
        return {
          id: zid,
          name: r.zone_name || `Zone ${zid}`,
          borough: r.borough || "Unknown",
          req: sReq,
          batchReq: bReq,
          pickups60m: tz ? tz.pickup_trip_count_60m : null,
          base: baseVal,
          stage,
          reconStatus: rSt,
          reconReason: r.reconciliation_reason || "",
          comp: compPct,
          delta,
          ...zoneColor(zid),
        };
      });
      zones.sort((a, b) => (Number(b.req) || 0) - (Number(a.req) || 0) || a.id - b.id);
    } else if (trafficZones.length) {
      zones = trafficZones.map((tz) => {
        const zid = Number(tz.zone_id);
        const baseObj = baselines[String(zid)];
        return {
          id: zid,
          name: tz.zone_name || `Zone ${zid}`,
          borough: tz.borough || "Unknown",
          req: null,
          batchReq: null,
          pickups60m: tz.pickup_trip_count_60m,
          base: baseObj && baseObj.all_days != null ? Number(baseObj.all_days) : null,
          stage: "PENDING",
          reconStatus: "pending",
          reconReason: "serving_60m_only",
          comp: null,
          delta: null,
          ...zoneColor(zid),
        };
      });
    }

    // Windows (up to last 5)
    const rawWindows = (live.windows || []).slice(-5);
    const windows = rawWindows.map((w, idx) => {
      const dots = [];
      if (w.publication_status === "published") dots.push("#10b981");
      else dots.push("#f59e0b");
      if (alerts.length) dots.push("#7c3aed");
      return {
        slot: `W${idx + 1}`,
        time: formatNY(w.window_start, "hm"),
        windowStartIso: w.window_start,
        label: `${formatNY(w.window_start, "hm")}–${formatNY(w.window_end, "hm")} EST · ${formatNY(w.window_start, "date")}`,
        publicationStatus: w.publication_status,
        dots,
      };
    });

    // Timeline from real alerts + batch runs
    const timeline = [];
    alerts.slice(-20).reverse().forEach((a) => {
      const kind = String(a.alert_type || a.type || "alert");
      const isSpike = kind.toLowerCase().includes("spike");
      const at = a.bucket_start || a.evaluated_at || a.window_start;
      const ratioTxt = a.ratio != null ? `ratio ${Number(a.ratio).toFixed(2)}x` : (a.reason || "triggered");
      timeline.push({
        winIdx: null,
        windowStartIso: a.window_start || null,
        time: formatNY(at, "hms"),
        end: a.bucket_end ? formatNY(a.bucket_end, "hms") : formatNY(a.evaluated_at || at, "hms"),
        title: `${isSpike ? "Spike 15s" : "Baseline Crossing"} · Zone ${a.zone_id ?? "?"}`,
        sub: a.current_count != null
          ? `Count ${a.current_count}${a.previous_count != null ? ` (prev ${a.previous_count})` : ""} · ${ratioTxt}`
          : (a.reason || kind),
        status: isSpike ? "live" : "ok",
        statusText: isSpike ? "Spike" : "Baseline",
        role: "STREAM S1",
        roleCls: "role-s1",
      });
    });
    if (latestWinWithBatch) {
      timeline.push({
        winIdx: null,
        windowStartIso: latestWinWithBatch.window_start,
        time: formatNY(latestWinWithBatch.window_start, "hm"),
        end: formatNY(latestWinWithBatch.window_end, "hm"),
        title: `Batch 15m · ${latestWinWithBatch.batch_version || "Published"}`,
        sub: `B1:${latestWinWithBatch.b1_status || "-"} B2:${latestWinWithBatch.b2_status || "-"} B3:${latestWinWithBatch.b3_status || "-"} · ${rStatus}`,
        status: rStatus === "mismatch" ? "live" : "done",
        statusText: rStatus === "equal" ? "Published" : rStatus.toUpperCase(),
        role: "BATCH 15M",
        roleCls: "role-batch",
      });
    }

    const clockStatus = sim ? sim.status : (payload.mode === "live" ? "LIVE" : "BATCH-ONLY");
    const clockAt = sim ? formatNY(sim.now || sim.simulation_at, "datetime") : formatNY(live.as_of, "datetime");
    const clockSpeed = sim && sim.speed ? `${sim.speed}x` : "1x";

    return {
      isLive: true,
      replayId,
      scopeId,
      asOf: live.as_of,
      selectedWindowStart: live.selected_window_start,
      label: `Live: ${replayId}`,
      subtitle: `Live ${payload.mode || "v2"} · Scope ${scopeId} · Reconcile: ${rStatus}`,
      clock: { status: clockStatus, at: clockAt, speed: clockSpeed },
      kpis: {
        requests: req15,
        requestsDelta,
        requestsTone,
        requestsCompare: hasAnyBaseline ? `vs B1 sum ${baselineSum.toFixed(1)}` : "15m stream window",
        pickups: pickups60,
        pickupsDelta,
        pickupsTone,
        pickupsCompare: "Serving View 60m",
        completed: comp15,
        completedDelta,
        completedTone,
        completedCompare: "15m global total",
        reconcileRate,
        reconcileBadge,
        reconcileTone,
        batchTime,
      },
      trendsByRange,
      breakdowns: {
        requests: reqBreakdown,
        trips: tripBreakdown,
        recon: reconBreakdown,
      },
      zones,
      windows,
      timeline,
      raw: {
        traffic,
        dailyPickups: live.daily_pickups,
        batchRuns: live.windows || [],
        globalRecon: globalR,
        oltp,
        alerts,
        minutesCount: minutes60.length,
        mode: payload.mode,
      },
    };
  }

  // ==================== RENDER HEADER, BOROUGHS & KPIS ====================
  function syncBoroughOptions() {
    const sel = $("boroughSelect");
    const boroughs = Array.from(new Set(currentData().zones.map((z) => z.borough).filter(Boolean))).sort();
    const prev = currentBorough;
    sel.innerHTML = `<option value="ALL">All boroughs</option>` + boroughs
      .map((b) => `<option value="${escapeHtml(b)}">${escapeHtml(b)}</option>`)
      .join("");
    if (prev !== "ALL" && boroughs.includes(prev)) {
      sel.value = prev;
    } else {
      currentBorough = "ALL";
      sel.value = "ALL";
    }
  }

  function renderHeaderAndKpis() {
    const d = currentData();
    const modeBadge = $("modeBadge");
    if (d.isLive && liveApiAvailable) {
      modeBadge.textContent = d.clock.status === "RUNNING" ? "LIVE · AUTO 3S" : `LIVE · ${d.clock.status}`;
      modeBadge.classList.add("live");
    } else {
      modeBadge.textContent = "SNAPSHOT";
      modeBadge.classList.remove("live");
    }

    const updated = new Date().toLocaleTimeString();
    $("pageSubtitle").innerHTML = `${escapeHtml(d.subtitle)} &middot; <span class="mono" id="lastUpdated">Updated ${escapeHtml(updated)}</span>`;

    $("kpiRequests").textContent = fmtInt(d.kpis.requests);
    $("kpiRequestsDelta").textContent = d.kpis.requestsDelta;
    $("kpiRequestsDelta").className = `delta-pill ${d.kpis.requestsTone || "delta-green"} mono`;
    $("kpiRequestsCompare").textContent = d.kpis.requestsCompare || "vs B1 baseline";

    $("kpiPickups").textContent = fmtInt(d.kpis.pickups);
    $("kpiPickupsDelta").textContent = d.kpis.pickupsDelta;
    $("kpiPickupsDelta").className = `delta-pill ${d.kpis.pickupsTone || "delta-green"} mono`;
    $("kpiPickupsCompare").textContent = d.kpis.pickupsCompare || "Serving View 60m";

    $("kpiCompleted").textContent = fmtInt(d.kpis.completed);
    $("kpiCompletedDelta").textContent = d.kpis.completedDelta;
    $("kpiCompletedDelta").className = `delta-pill ${d.kpis.completedTone || "delta-amber"} mono`;
    $("kpiCompletedCompare").textContent = d.kpis.completedCompare || "15m global total";

    $("kpiReconcileRate").textContent = d.kpis.reconcileRate;
    $("kpiReconcileBadge").textContent = d.kpis.reconcileBadge;
    $("kpiReconcileBadge").className = `delta-pill ${d.kpis.reconcileTone || "delta-green"} mono`;
    $("kpiBatchTime").textContent = d.kpis.batchTime;

    $("simStateBadge").textContent = d.clock.status;
    $("simClockReadout").textContent = d.clock.at;
    $("simSpeedReadout").textContent = d.clock.speed;
    $("simMiniBadge").textContent = d.clock.status;
    $("simMiniClock").textContent = d.clock.at.split(" ").slice(1).join(" ") || d.clock.at;

    const alertCount = d.timeline.filter((x) => x.role === "STREAM S1").length;
    $("navAlertCount").textContent = alertCount;
    $("bellDot").hidden = alertCount === 0;
  }

  // ==================== CONTEXTUAL SUB-VIEW DETAIL PANEL ====================
  function renderViewDetail() {
    const section = $("viewDetailSection");
    if (currentView === "dashboard") {
      section.hidden = true;
      return;
    }
    section.hidden = false;
    const d = currentData();
    const raw = d.raw || {};
    $("viewDetailTitle").textContent = VIEW_TITLES[currentView] || "Detail View";

    if (currentView === "traffic") {
      $("viewDetailSub").textContent = "STREAM S2 SERVING VIEW 60M + BATCH 3 DAILY PICKUP AVERAGE";
      const tZones = (raw.traffic && raw.traffic.zones) || d.zones.map((z) => ({
        zone_id: z.id, zone_name: z.name, borough: z.borough,
        pickup_trip_count_60m: z.pickups60m, final_minutes: 15, coverage: "partial", provisional_current_minute: 0,
      }));
      const dailyRows = (raw.dailyPickups && raw.dailyPickups.rows) || [];
      const dailyByZone = new Map(dailyRows.map((r) => [Number(r.zone_id), r]));
      if (!tZones.length) {
        $("viewDetailBody").innerHTML = `<div class="empty-state">No Serving View 60m data available yet.</div>`;
        return;
      }
      const trs = tZones.slice(0, 15).map((z) => {
        const b3 = dailyByZone.get(Number(z.zone_id));
        return `
          <tr>
            <td class="mono">#${escapeHtml(z.zone_id)}</td>
            <td>${escapeHtml(z.zone_name || `Zone ${z.zone_id}`)} <span class="zone-sub">(${escapeHtml(z.borough || "Unknown")})</span></td>
            <td class="mono" style="font-weight:700">${fmtInt(z.pickup_trip_count_60m)}</td>
            <td><span class="stage-pill ${z.coverage === "complete" ? "stage-equal" : "stage-pending"}">${escapeHtml(z.coverage || "partial")}</span></td>
            <td class="mono">${fmtInt(z.final_minutes)} / 60</td>
            <td class="mono">${fmtInt(z.provisional_current_minute)}</td>
            <td class="mono col-right">${b3 ? fmtFloat(b3.average_pickup_trips, 2) : "N/A"}</td>
          </tr>`;
      }).join("");
      $("viewDetailBody").innerHTML = `
        <div class="table-scroll">
          <table class="data-table">
            <thead><tr><th>ZONE</th><th>NAME / BOROUGH</th><th>PICKUPS 60M</th><th>COVERAGE</th><th>FINAL MINS</th><th>OPEN MIN</th><th class="col-right">DAILY AVG (B3)</th></tr></thead>
            <tbody>${trs}</tbody>
          </table>
        </div>`;
      return;
    }

    if (currentView === "alerts") {
      const s1 = d.timeline.filter((e) => e.role === "STREAM S1");
      $("viewDetailSub").textContent = `STREAM S1 KAFKA TAXI-ALERTS · ${s1.length} ACTIVE ALERTS`;
      if (!s1.length) {
        $("viewDetailBody").innerHTML = `<div class="empty-state">No S1 Baseline or Spike 15s alerts recorded for this window.</div>`;
        return;
      }
      $("viewDetailBody").innerHTML = `<div class="detail-grid">${s1.slice(0, 8).map((ev) => `
        <div class="detail-stat-box">
          <span class="detail-stat-label">${escapeHtml(ev.time)} · ${escapeHtml(ev.statusText)}</span>
          <strong style="font-size:13px">${escapeHtml(ev.title)}</strong>
          <span class="detail-stat-sub">${escapeHtml(ev.sub)}</span>
        </div>`).join("")}</div>`;
      return;
    }

    if (currentView === "reconcile") {
      $("viewDetailSub").textContent = "FULL OUTER JOIN · GLOBAL 5-METRIC RECONCILIATION";
      const g = raw.globalRecon || {};
      const metrics = [
        ["Requests", "request_count"],
        ["Pickup Trips", "pickup_trip_count"],
        ["Dropoff Requests", "dropoff_request_count"],
        ["Completed Trips", "completed_trip_count"],
        ["Shared Trips", "shared_trip_count"],
      ];
      const trs = metrics.map(([label, key]) => {
        const b = g["batch_" + key];
        const s = g["stream_" + key];
        const delta = g["delta_" + key];
        const color = delta == null ? "#8c95a6" : delta === 0 ? "#047857" : "#b91c1c";
        return `
          <tr>
            <td><strong>${escapeHtml(label)}</strong></td>
            <td class="mono">${fmtInt(b)}</td>
            <td class="mono">${fmtInt(s)}</td>
            <td class="mono col-right" style="font-weight:700;color:${color}">${delta == null ? "pending" : delta === 0 ? "0 (exact)" : (delta > 0 ? `+${delta}` : delta)}</td>
          </tr>`;
      }).join("");
      $("viewDetailBody").innerHTML = `
        <div class="table-scroll">
          <table class="data-table">
            <thead><tr><th>METRIC (15M GLOBAL)</th><th>BATCH</th><th>STREAM</th><th class="col-right">DELTA (S&minus;B)</th></tr></thead>
            <tbody>${trs}</tbody>
          </table>
        </div>`;
      return;
    }

    if (currentView === "matching") {
      $("viewDetailSub").textContent = "STREAM 3 H3 RES-9 IN-MEMORY MATCHING + OLTP 3A STATE";
      const oltp = raw.oltp;
      if (!oltp) {
        $("viewDetailBody").innerHTML = `<div class="empty-state">OLTP 3A dispatch store is not attached to this API instance.</div>`;
        return;
      }
      const totalReq = (oltp.requests || []).reduce((s, r) => s + Number(r.total || 0), 0);
      const totalTrips = (oltp.trips || []).reduce((s, r) => s + Number(r.total || 0), 0);
      const sharedTrips = (oltp.trips || []).filter((r) => r.trip_mode === "shared").reduce((s, r) => s + Number(r.total || 0), 0);
      const backlog = oltp.backlog || {};
      $("viewDetailBody").innerHTML = `
        <div class="detail-grid">
          <div class="detail-stat-box"><span class="detail-stat-label">OLTP Ride Requests</span><span class="detail-stat-val">${fmtInt(totalReq)}</span><span class="detail-stat-sub">${escapeHtml((oltp.requests || []).map((r) => `${r.status}: ${r.total}`).join(" · ") || "No rows")}</span></div>
          <div class="detail-stat-box"><span class="detail-stat-label">Dispatched Trips</span><span class="detail-stat-val">${fmtInt(totalTrips)}</span><span class="detail-stat-sub">Shared (H3 <=500m): ${fmtInt(sharedTrips)}</span></div>
          <div class="detail-stat-box"><span class="detail-stat-label">Outbox Backlog</span><span class="detail-stat-val">${fmtInt((backlog.state_outbox || 0) + (backlog.pickups || 0))}</span><span class="detail-stat-sub">State: ${fmtInt(backlog.state_outbox)} · Pickups: ${fmtInt(backlog.pickups)}</span></div>
        </div>`;
      return;
    }

    if (currentView === "batches") {
      $("viewDetailSub").textContent = "SPARK BATCH 15M PUBLICATION BARRIER (B1 + B2 + B3)";
      const runs = raw.batchRuns || [];
      if (!runs.length) {
        $("viewDetailBody").innerHTML = `<div class="empty-state">No published Batch 15m runs yet for scope ${escapeHtml(d.scopeId)}.</div>`;
        return;
      }
      const trs = runs.map((r) => `
        <tr>
          <td class="mono">${escapeHtml(r.batch_version || "open")}</td>
          <td class="mono">${escapeHtml(formatNY(r.window_end || r.cutoff, "datetime"))}</td>
          <td><span class="stage-pill ${r.publication_status === "published" ? "stage-equal" : "stage-pending"}">${escapeHtml(r.publication_status || "open")}</span></td>
          <td class="mono">${escapeHtml(r.b1_status || "—")}</td>
          <td class="mono">${escapeHtml(r.b2_status || "—")}</td>
          <td class="mono">${escapeHtml(r.b3_status || "—")}</td>
          <td class="mono col-right">${r.seconds != null ? `${r.seconds}s` : "—"}</td>
        </tr>`).join("");
      $("viewDetailBody").innerHTML = `
        <div class="table-scroll">
          <table class="data-table">
            <thead><tr><th>BATCH VERSION</th><th>CUTOFF (NYC)</th><th>STATUS</th><th>B1</th><th>B2</th><th>B3</th><th class="col-right">DURATION</th></tr></thead>
            <tbody>${trs}</tbody>
          </table>
        </div>`;
      return;
    }

    if (currentView === "storage") {
      $("viewDetailSub").textContent = "DUAL-STORE TOPOLOGY · OLTP 3A (0 POSTGIS) VS OLAP 3B (POSTGIS)";
      const oltp = raw.oltp;
      const reqCount = oltp ? (oltp.requests || []).reduce((s, r) => s + Number(r.total || 0), 0) : null;
      const tripCount = oltp ? (oltp.trips || []).reduce((s, r) => s + Number(r.total || 0), 0) : null;
      $("viewDetailBody").innerHTML = `
        <div class="detail-grid">
          <div class="detail-stat-box">
            <span class="detail-stat-label">3A · OLTP Operational (Pure B-Tree)</span>
            <span class="detail-stat-val">${oltp ? "CONNECTED" : "READ-ONLY / N/A"}</span>
            <span class="detail-stat-sub">Requests: ${fmtInt(reqCount)} · Trips: ${fmtInt(tripCount)} · 0 PostGIS · Single-Writer</span>
          </div>
          <div class="detail-stat-box">
            <span class="detail-stat-label">3B · OLAP Analytics &amp; Serving (PostGIS)</span>
            <span class="detail-stat-val">${d.isLive ? "CONNECTED" : "SNAPSHOT"}</span>
            <span class="detail-stat-sub">Zones loaded: ${fmtInt(d.zones.length)} · Minute buckets (60m): ${fmtInt(raw.minutesCount)} · Batch runs: ${fmtInt((raw.batchRuns || []).length)}</span>
          </div>
        </div>`;
    }
  }

  // ==================== SMOOTH SVG SPLINE CHART (1:1 ASPECT, LAYERED HOVER) ====================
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
    const d = currentTrends();
    const svg = $("trendChartSvg");
    const wrap = $("trendChartWrap");
    $("chartCaption").textContent = d.caption || "EVENTS / MINUTE · SPARK S1 & S2";

    const rect = wrap.getBoundingClientRect();
    const W = Math.max(320, Math.round(rect.width || 760));
    const H = Math.max(210, Math.round(rect.height || 248));
    svg.setAttribute("viewBox", `0 0 ${W} ${H}`);

    const n = d.labels ? d.labels.length : 0;
    if (n === 0) {
      chartGeometry = null;
      svg.innerHTML = `<text x="${(W / 2).toFixed(1)}" y="${(H / 2).toFixed(1)}" text-anchor="middle" font-family="Inter, sans-serif" font-size="13" fill="#9ca3af">No time-series data for this window yet</text>`;
      $("chartTooltip").hidden = true;
      return;
    }

    if (activeHighlightIdx >= n || activeHighlightIdx < 0) {
      activeHighlightIdx = Math.min(n - 1, Math.max(0, d.highlightIdx || 0));
    }

    const padL = 42, padR = 20, padT = 18, padB = 34;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;

    const allVals = [];
    SERIES_META.forEach((s) => {
      if (activeSeries.has(s.key) && Array.isArray(d[s.key])) {
        d[s.key].forEach((v) => { if (v != null && Number.isFinite(Number(v))) allVals.push(Number(v)); });
      }
    });
    const maxVal = Math.max(5, ...allVals) * 1.15;
    const xAt = (i) => (n === 1 ? padL + plotW / 2 : padL + (plotW * i) / (n - 1));
    const yAt = (v) => padT + plotH - (Number(v) / maxVal) * plotH;

    // Limit visible X labels so dense 60m charts stay readable
    const maxLabels = Math.max(4, Math.floor(plotW / 68));
    const labelStep = Math.max(1, Math.ceil(n / maxLabels));

    let baseHtml = `
      <defs>
        <pattern id="hatchLavender" width="7" height="7" patternTransform="rotate(45 0 0)" patternUnits="userSpaceOnUse">
          <rect width="7" height="7" fill="#ede9fe" fill-opacity="0.55"/>
          <line x1="0" y1="0" x2="0" y2="7" stroke="#c4b5fd" stroke-width="2.2"/>
        </pattern>
      </defs>
      <g id="chartBaseLayer">
    `;

    for (let step = 0; step <= 4; step++) {
      const val = (maxVal * step) / 4;
      const y = yAt(val);
      baseHtml += `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#edf0f4" stroke-width="1"/>`;
      baseHtml += `<text x="${padL - 8}" y="${(y + 3.5).toFixed(1)}" text-anchor="end" font-family="JetBrains Mono, monospace" font-size="10" fill="#9ca3af">${Math.round(val)}</text>`;
    }

    // Hover layer sits beneath curves so curves remain sharp
    baseHtml += `</g><g id="chartBandLayer"></g><g id="chartCurvesLayer">`;

    SERIES_META.forEach((s) => {
      if (!activeSeries.has(s.key) || !Array.isArray(d[s.key])) return;
      const pts = [];
      d[s.key].forEach((v, i) => {
        if (v != null && Number.isFinite(Number(v))) pts.push([xAt(i), yAt(v)]);
      });
      if (pts.length >= 2) {
        baseHtml += `<path d="${smoothPath(pts)}" fill="none" stroke="${s.color}" stroke-width="2.2" stroke-linecap="round"/>`;
      } else if (pts.length === 1) {
        baseHtml += `<circle cx="${pts[0][0].toFixed(1)}" cy="${pts[0][1].toFixed(1)}" r="4" fill="${s.color}"/>`;
      }
    });

    baseHtml += `</g><g id="chartAxisLayer">`;
    d.labels.forEach((lbl, i) => {
      if (i % labelStep === 0 || i === n - 1) {
        baseHtml += `<text class="x-tick" data-idx="${i}" x="${xAt(i).toFixed(1)}" y="${H - 11.5}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="10" fill="#9ca3af">${escapeHtml(lbl)}</text>`;
      }
    });
    baseHtml += `</g><g id="chartHoverDotsLayer"></g><g id="chartHitLayer">`;

    const colW = n === 1 ? plotW : plotW / (n - 1);
    d.labels.forEach((_, i) => {
      const x = xAt(i);
      baseHtml += `<rect class="chart-hit" data-idx="${i}" x="${(x - colW / 2).toFixed(1)}" y="${padT}" width="${colW.toFixed(1)}" height="${plotH + 28}" fill="transparent" style="cursor:pointer"/>`;
    });
    baseHtml += `</g>`;

    svg.innerHTML = baseHtml;
    chartGeometry = { d, W, H, padL, padR, padT, padB, plotW, plotH, n, xAt, yAt };

    svg.querySelectorAll(".chart-hit").forEach((el) => {
      el.addEventListener("mouseenter", () => {
        activeHighlightIdx = Number(el.dataset.idx);
        updateChartHighlight(true);
      });
      el.addEventListener("click", () => {
        const idx = Number(el.dataset.idx);
        pinnedHighlightIdx = pinnedHighlightIdx === idx ? null : idx;
        activeHighlightIdx = idx;
        updateChartHighlight(true);
      });
    });

    updateChartHighlight(pinnedHighlightIdx !== null);
  }

  function updateChartHighlight(showTooltip) {
    if (!chartGeometry) return;
    const { d, H, padT, plotW, plotH, n, xAt, yAt } = chartGeometry;
    const i = Math.min(n - 1, Math.max(0, activeHighlightIdx));
    const hx = xAt(i);
    const bandW = Math.min(44, Math.max(14, plotW / Math.max(1, n)));

    const bandLayer = $("chartBandLayer");
    const dotsLayer = $("chartHoverDotsLayer");
    if (!bandLayer || !dotsLayer) return;

    bandLayer.innerHTML = `<rect x="${(hx - bandW / 2).toFixed(1)}" y="${padT}" width="${bandW.toFixed(1)}" height="${plotH}" rx="8" fill="url(#hatchLavender)"/>`;

    let dotsHtml = "";
    SERIES_META.forEach((s) => {
      if (!activeSeries.has(s.key) || !Array.isArray(d[s.key])) return;
      const v = d[s.key][i];
      if (v == null || !Number.isFinite(Number(v))) return;
      dotsHtml += `<circle cx="${hx.toFixed(1)}" cy="${yAt(v).toFixed(1)}" r="4.6" fill="#ffffff" stroke="${s.color}" stroke-width="2.3"/>`;
    });

    const lbl = d.labels[i] || "";
    const pillW = Math.max(48, lbl.length * 7 + 16);
    dotsHtml += `<rect x="${(hx - pillW / 2).toFixed(1)}" y="${H - 25}" width="${pillW}" height="20" rx="10" fill="#111115"/>`;
    dotsHtml += `<text x="${hx.toFixed(1)}" y="${H - 11.5}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="10" font-weight="700" fill="#ffffff">${escapeHtml(lbl)}</text>`;
    dotsLayer.innerHTML = dotsHtml;

    const tt = $("chartTooltip");
    if (!showTooltip) {
      tt.hidden = true;
      return;
    }

    const req = d.requests[i];
    const base = d.baseline[i];
    let pctText = "No B1";
    let pctCls = "delta-amber";
    if (base != null && req != null) {
      if (Number(base) === 0) {
        pctText = Number(req) > 0 ? "from 0" : "0 vs 0";
        pctCls = Number(req) > 0 ? "delta-green" : "delta-amber";
      } else {
        const pct = Math.round(((Number(req) - Number(base)) / Number(base)) * 100);
        pctText = `${pct >= 0 ? "+" : ""}${pct}% vs B1`;
        pctCls = pct >= 0 ? "delta-green" : "delta-amber";
      }
    }

    let rowsHtml = "";
    SERIES_META.forEach((s) => {
      if (!activeSeries.has(s.key) || !Array.isArray(d[s.key])) return;
      const val = d[s.key][i];
      rowsHtml += `
        <div class="tt-row">
          <span class="tt-left"><span class="dot" style="background:${s.color}"></span>${escapeHtml(s.label)}</span>
          <span class="tt-val">${val == null ? "N/A" : escapeHtml(String(val))}</span>
        </div>`;
    });

    tt.innerHTML = `
      <div class="tt-head">
        <span class="tt-title mono">${escapeHtml(lbl)}${pinnedHighlightIdx === i ? " (pinned)" : ""}</span>
        <span class="delta-pill ${pctCls} mono">${escapeHtml(pctText)}</span>
      </div>
      ${rowsHtml}
    `;
    const frac = n <= 1 ? 0.5 : i / (n - 1);
    tt.style.left = frac > 0.58 ? "auto" : `${Math.min(64, frac * 80 + 8)}%`;
    tt.style.right = frac > 0.58 ? `${Math.max(4, (1 - frac) * 76 + 8)}%` : "auto";
    tt.hidden = false;
  }

  // ==================== BREAKDOWN (MUTUALLY EXCLUSIVE GRAINS, NO 0% FAKE WIDTH) ====================
  function renderBreakdown() {
    const titles = {
      requests: ["Request Breakdown", "OLTP 3A PURE B-TREE · REQUEST STATUS MIX"],
      trips: ["Trip Breakdown", "OLTP 3A · TRIP MODE & STATUS MIX"],
      recon: ["Reconciliation Mix", "OLAP 3B · ZONE RECONCILIATION STATUS"],
    };
    const [title, caption] = titles[currentBreakdown] || titles.requests;
    $("breakdownTitle").textContent = title;
    $("breakdownCaption").textContent = caption;

    const items = (currentData().breakdowns && currentData().breakdowns[currentBreakdown]) || [];
    const total = items.reduce((acc, it) => acc + Math.max(0, Number(it.count) || 0), 0);
    const nonZero = items.filter((it) => Number(it.count) > 0);

    if (!nonZero.length) {
      $("breakdownLeaders").innerHTML = "";
      $("breakdownBar").innerHTML = `<div class="bar-seg bar-seg-empty">No data recorded for this breakdown yet</div>`;
    } else {
      $("breakdownLeaders").innerHTML = nonZero.map((it) => {
        const pct = (it.count / total) * 100;
        return `
          <div class="leader-col" style="flex: ${pct} 1 0%">
            <span class="leader-label" title="${escapeHtml(it.name)}">${escapeHtml(it.name)}</span>
            <span class="leader-stem"></span>
          </div>`;
      }).join("");

      $("breakdownBar").innerHTML = nonZero.map((it) => {
        const rawPct = (it.count / total) * 100;
        const label = rawPct >= 12 ? `${rawPct.toFixed(1)}%` : "";
        return `<div class="bar-seg ${escapeHtml(it.cls)}" style="flex: ${rawPct} 1 0%" title="${escapeHtml(it.name)}: ${it.count} (${rawPct.toFixed(1)}%)">${label}</div>`;
      }).join("");
    }

    if (!items.length) {
      $("breakdownLegend").innerHTML = `<div class="empty-state">No categories available</div>`;
      return;
    }

    $("breakdownLegend").innerHTML = items.map((it) => {
      const rawPct = total > 0 ? (it.count / total) * 100 : 0;
      const swatchStyle = it.cls === "seg-hatched"
        ? "background:#111115; background-image:repeating-linear-gradient(-45deg,rgba(255,255,255,.3) 0 2px,transparent 2px 5px)"
        : `background:${escapeHtml(it.swatch)}`;
      return `
        <div class="legend-row">
          <span class="swatch" style="${swatchStyle}"></span>
          <span class="legend-name">${escapeHtml(it.name)}</span>
          <span class="legend-count">${fmtInt(it.count)}</span>
          <span class="legend-pct">${rawPct.toFixed(1)}%</span>
        </div>`;
    }).join("");
  }

  // ==================== ZONE RECONCILIATION TABLE ====================
  function baseFilteredZones() {
    return currentData().zones.filter((z) => {
      if (currentBorough !== "ALL" && z.borough !== currentBorough) return false;
      if (searchQuery) {
        const hay = `${z.id} ${z.name} ${z.borough} ${z.stage} ${z.reconStatus || ""}`.toLowerCase();
        if (!hay.includes(searchQuery)) return false;
      }
      return true;
    });
  }

  function filteredZones() {
    return baseFilteredZones().filter((z) => {
      if (currentFilter === "equal") return z.reconStatus === "equal" || z.stage === "EQUAL";
      if (currentFilter === "alert") return z.stage === "SPIKE" || z.stage === "BASELINE";
      if (currentFilter === "pending") return z.reconStatus === "pending" || z.stage === "PENDING";
      if (currentFilter === "mismatch") return z.reconStatus === "mismatch" || z.stage === "MISMATCH";
      if (currentFilter === "zero") return z.req === 0 || z.stage === "ZERO";
      return true;
    });
  }

  function syncFilterTabsUI() {
    $("tableFilterTabs").querySelectorAll(".seg-btn").forEach((b) => {
      b.classList.toggle("active", b.dataset.filter === currentFilter);
    });
  }

  function syncSelectAllCheckbox(visibleRows) {
    const cb = $("selectAllRows");
    if (!visibleRows.length) {
      cb.checked = false;
      cb.indeterminate = false;
      return;
    }
    const visibleSelected = visibleRows.filter((z) => selectedZones.has(z.id)).length;
    cb.checked = visibleSelected === visibleRows.length;
    cb.indeterminate = visibleSelected > 0 && visibleSelected < visibleRows.length;
  }

  function updateBulkBar() {
    const validIds = new Set(currentData().zones.map((z) => z.id));
    for (const id of Array.from(selectedZones)) {
      if (!validIds.has(id)) selectedZones.delete(id);
    }
    const bar = $("bulkBar");
    $("bulkCount").textContent = selectedZones.size;
    bar.hidden = selectedZones.size === 0;
  }

  async function inspectZoneTrend(zoneId) {
    const d = currentData();
    if (!d.isLive || !liveApiAvailable || !d.replayId || !d.asOf) return;
    try {
      const url = `/replays/${encodeURIComponent(d.replayId)}/zones/${encodeURIComponent(zoneId)}/trend?as_of=${encodeURIComponent(d.asOf)}`;
      const res = await fetch(url, { headers: { Accept: "application/json" } });
      if (!res.ok) return;
      const body = await res.json();
      const tr = body.trend || {};
      if (tr.status === "available" && Array.isArray(tr.pairs) && tr.pairs.length) {
        const last = tr.pairs[tr.pairs.length - 1];
        showToast(`Zone #${zoneId} B2 Trend (K=${tr.K}): latest gradient ${Number(last.gradient).toFixed(2)} req/min`);
      } else {
        showToast(`Zone #${zoneId} B2 Trend: ${tr.status || "unavailable"} (${tr.reason || "need >= K consecutive windows"})`);
      }
    } catch {
      // Ignore transient lookup failures
    }
  }

  function renderTable() {
    const scoped = baseFilteredZones();
    $("zoneCountPill").textContent = scoped.length;
    $("tabAllCount").textContent = scoped.length;
    $("tabEqualCount").textContent = scoped.filter((z) => z.reconStatus === "equal" || z.stage === "EQUAL").length;
    $("tabAlertCount").textContent = scoped.filter((z) => z.stage === "SPIKE" || z.stage === "BASELINE").length;
    $("tabPendingCount").textContent = scoped.filter((z) => z.reconStatus === "pending" || z.stage === "PENDING").length;
    $("tabMismatchCount").textContent = scoped.filter((z) => z.reconStatus === "mismatch" || z.stage === "MISMATCH").length;
    $("tabZeroCount").textContent = scoped.filter((z) => z.req === 0 || z.stage === "ZERO").length;
    syncFilterTabsUI();

    const rows = filteredZones();
    const tbody = $("zoneTableBody");
    if (!rows.length) {
      tbody.innerHTML = `<tr><td colspan="6" class="empty-state">No matching zones for current filter</td></tr>`;
      syncSelectAllCheckbox(rows);
      updateBulkBar();
      return;
    }

    const stageCls = {
      EQUAL: "stage-equal",
      BASELINE: "stage-baseline",
      SPIKE: "stage-spike",
      ZERO: "stage-zero",
      PENDING: "stage-pending",
      MISMATCH: "stage-mismatch",
    };
    const barCol = {
      EQUAL: "#10b981",
      BASELINE: "#7c3aed",
      SPIKE: "#f59e0b",
      ZERO: "#06b6d4",
      PENDING: "#9ca3af",
      MISMATCH: "#ef4444",
    };

    tbody.innerHTML = rows.map((z) => {
      const checked = selectedZones.has(z.id) ? "checked" : "";
      const stage = z.stage || "PENDING";
      const cls = stageCls[stage] || "stage-pending";
      const col = barCol[stage] || "#9ca3af";
      const deltaTxt = z.delta === null || z.delta === undefined
        ? "pending"
        : z.delta === 0
          ? "0 (exact)"
          : (z.delta > 0 ? `+${z.delta}` : String(z.delta));
      const deltaCol = z.delta === null || z.delta === undefined
        ? "#8c95a6"
        : z.delta === 0
          ? "#047857"
          : "#b91c1c";
      const compHtml = z.comp != null
        ? `<div class="prob-cell"><div class="prob-track"><div class="prob-fill" style="width:${Math.min(100, Math.max(0, z.comp))}%;background:${col}"></div></div><span class="mono" style="font-size:11.5px;color:#4b5563">${z.comp}%</span></div>`
        : `<span class="mono" style="font-size:11.5px;color:#8c95a6">B: ${fmtInt(z.batchReq)}</span>`;

      return `
        <tr class="${currentData().isLive ? "zone-row-clickable" : ""}" data-zone-id="${z.id}">
          <td class="col-check"><input type="checkbox" class="row-check" data-id="${z.id}" ${checked} aria-label="Select zone ${escapeHtml(z.id)}"/></td>
          <td>
            <div class="zone-cell">
              <div class="zone-avatar" style="background:${escapeHtml(z.color)};color:${escapeHtml(z.ink)}">#${escapeHtml(z.id)}</div>
              <div>
                <div class="zone-name">${escapeHtml(z.name)}</div>
                <div class="zone-sub">${escapeHtml(z.borough)} &middot; B1 ${fmtFloat(z.base, 1)}</div>
              </div>
            </div>
          </td>
          <td class="mono" style="font-weight:700">${fmtInt(z.req)}</td>
          <td><span class="stage-pill ${cls}">${escapeHtml(stage)}</span></td>
          <td>${compHtml}</td>
          <td class="col-right mono" style="font-weight:600;color:${deltaCol}">${escapeHtml(deltaTxt)}</td>
        </tr>`;
    }).join("");

    tbody.querySelectorAll(".row-check").forEach((cb) => {
      cb.addEventListener("click", (e) => e.stopPropagation());
      cb.addEventListener("change", () => {
        const id = Number(cb.dataset.id);
        if (cb.checked) selectedZones.add(id); else selectedZones.delete(id);
        syncSelectAllCheckbox(rows);
        updateBulkBar();
      });
    });

    if (currentData().isLive) {
      tbody.querySelectorAll("tr[data-zone-id]").forEach((tr) => {
        tr.addEventListener("click", () => inspectZoneTrend(Number(tr.dataset.zoneId)));
      });
    }

    syncSelectAllCheckbox(rows);
    updateBulkBar();
  }

  // ==================== WINDOW STRIP & ALERT TIMELINE ====================
  function renderTimeline() {
    const d = currentData();
    const wins = d.windows || [];
    if (activeWindowIdx >= wins.length) activeWindowIdx = Math.max(0, wins.length - 1);

    const activeWin = wins[activeWindowIdx];
    $("timelineSub").textContent = activeWin ? (activeWin.label || `${activeWin.time} EST`) : "No windows yet";

    $("windowStrip").innerHTML = wins.length
      ? wins.map((w, idx) => {
          const dots = (w.dots || []).map((c) => `<span class="win-dot" style="background:${escapeHtml(c)}"></span>`).join("");
          return `
            <button class="win-tile ${idx === activeWindowIdx ? "active" : ""}" data-widx="${idx}">
              <span class="win-day">${escapeHtml(w.slot)}</span>
              <span class="win-num">${escapeHtml(w.time)}</span>
              <span class="win-dots">${dots}</span>
            </button>`;
        }).join("")
      : `<div class="empty-state" style="grid-column:1/-1;padding:10px">No 15m windows recorded</div>`;

    $("windowStrip").querySelectorAll(".win-tile").forEach((btn) => {
      btn.addEventListener("click", () => selectWindow(Number(btn.dataset.widx)));
    });

    const stMap = {
      live: { cls: "st-live", html: `<span class="pulse-dot"></span>` },
      ok:   { cls: "st-ok",   html: "" },
      info: { cls: "st-info", html: "" },
      done: { cls: "st-done", html: "" },
    };

    const filteredEvents = (d.timeline || []).filter((ev) => {
      if (!activeWin) return true;
      if (ev.winIdx != null) return ev.winIdx === activeWindowIdx;
      return true;
    });

    if (!filteredEvents.length) {
      $("timelineFeed").innerHTML = `<div class="empty-state">No alerts or publication events for this window.</div>`;
      return;
    }

    $("timelineFeed").innerHTML = filteredEvents.map((ev) => {
      const st = stMap[ev.status] || stMap.info;
      return `
        <div class="tl-row">
          <div class="tl-time">${escapeHtml(ev.time)}<br/>${escapeHtml(ev.end)}</div>
          <div class="tl-card ${ev.status === "live" ? "live" : ev.status === "done" ? "done" : ""}">
            <div class="tl-head">
              <span class="tl-title">${escapeHtml(ev.title)}</span>
              <span class="status-pill ${st.cls}">${st.html}${escapeHtml(ev.statusText)}</span>
            </div>
            <div class="tl-sub">${escapeHtml(ev.sub)}</div>
            <div class="tl-foot">
              <span class="mono" style="font-size:10.5px;color:#8c95a6">Kafka &middot; V2</span>
              <span class="role-chip ${escapeHtml(ev.roleCls || "role-batch")}">${escapeHtml(ev.role)}</span>
            </div>
          </div>
        </div>`;
    }).join("");
  }

  async function selectWindow(idx) {
    const d = currentData();
    if (!d.windows || !d.windows.length) return;
    activeWindowIdx = Math.min(d.windows.length - 1, Math.max(0, idx));
    const win = d.windows[activeWindowIdx];
    selectedWindowStartIso = win ? win.windowStartIso : null;
    if (d.isLive && liveApiAvailable && selectedWindowStartIso) {
      await syncLiveApi({ windowStart: selectedWindowStartIso });
      showToast(`Loaded window ${win.time} EST from Read API`);
    } else {
      renderTimeline();
      showToast(`Switched to Window ${win.time} EST`);
    }
  }

  // ==================== LIVE API SYNC & POLLING ====================
  function schedulePoll() {
    clearTimeout(livePollTimer);
    if (document.hidden || !liveApiAvailable) return;
    const d = currentData();
    if (!d.isLive) return;
    const st = String(d.clock.status || "").toUpperCase();
    const delay = (st === "RUNNING" || st === "WARMING_UP" || st === "STOPPING")
      ? 3000
      : (st === "READY" || st === "PAUSED" || st === "LIVE")
        ? 10000
        : 0;
    if (delay > 0) {
      livePollTimer = setTimeout(() => { syncLiveApi({ silent: true }); }, delay);
    }
  }

  async function syncLiveApi(opts = {}) {
    const qs = new URLSearchParams();
    if (opts.windowStart || selectedWindowStartIso) {
      qs.set("window_start", opts.windowStart || selectedWindowStartIso);
    }
    const url = `/api/dashboard/overview${qs.toString() ? `?${qs.toString()}` : ""}`;
    try {
      const res = await fetch(url, { headers: { Accept: "application/json" }, cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      liveApiAvailable = true;
      $("connectionMode").textContent = `connected · ${location.host || "local"}`;
      $("connDot").className = "conn-dot live";

      if (data.live) {
        const liveDs = buildLiveDataset(data);
        const key = `live:${liveDs.replayId}`;
        const existed = Boolean(DATASETS[key]);
        DATASETS[key] = liveDs;
        if (!existed) {
          const opt = document.createElement("option");
          opt.value = key;
          opt.textContent = liveDs.label;
          $("replaySelect").prepend(opt);
        }
        if (!userPinnedDataset || currentKey === key) {
          currentKey = key;
          $("replaySelect").value = key;
          const matchedWin = liveDs.windows.findIndex((w) => w.windowStartIso === liveDs.selectedWindowStart);
          activeWindowIdx = matchedWin >= 0 ? matchedWin : Math.max(0, liveDs.windows.length - 1);
        }
      } else if (data.simulation && data.simulation.status) {
        const cur = currentData();
        cur.clock.status = data.simulation.status;
        if (data.simulation.speed) cur.clock.speed = `${data.simulation.speed}x`;
        const ts = data.simulation.now || data.simulation.simulation_at;
        if (ts) cur.clock.at = formatNY(ts, "datetime");
      }

      renderAll();
      schedulePoll();
      return true;
    } catch {
      liveApiAvailable = false;
      $("connectionMode").textContent = "snapshot · offline";
      $("connDot").className = "conn-dot offline";
      clearTimeout(livePollTimer);
      renderAll();
      return false;
    }
  }

  function renderAll() {
    syncBoroughOptions();
    renderHeaderAndKpis();
    renderViewDetail();
    renderChart();
    renderBreakdown();
    renderTable();
    renderTimeline();
  }

  // ==================== MODAL HELPERS ====================
  function populateModal() {
    const d = currentData();
    const sel = $("modalZoneInput");
    if (d.zones.length) {
      sel.innerHTML = d.zones
        .map((z) => `<option value="${escapeHtml(z.id)}">${escapeHtml(z.id)} — ${escapeHtml(z.name)} (${escapeHtml(z.borough)})</option>`)
        .join("");
    } else {
      sel.innerHTML = `<option value="">No zones in current dataset</option>`;
    }
    const previewDisabled = Boolean(d.isLive && liveApiAvailable) || !d.zones.length;
    $("applySimBtn").disabled = previewDisabled;
    $("modalZoneInput").disabled = previewDisabled;
    $("previewNote").hidden = !(d.isLive && liveApiAvailable);
  }

  function openModal(triggerEl) {
    lastModalTrigger = triggerEl || document.activeElement;
    populateModal();
    $("simModal").hidden = false;
    const firstBtn = $("simModal").querySelector("button:not(:disabled)");
    if (firstBtn) firstBtn.focus();
  }

  function closeModal() {
    $("simModal").hidden = true;
    if (lastModalTrigger && typeof lastModalTrigger.focus === "function") {
      lastModalTrigger.focus();
    }
  }

  function switchView(view) {
    currentView = view;
    document.querySelectorAll(".nav-item[data-view]").forEach((b) => {
      b.classList.toggle("active", b.dataset.view === view);
    });
    $("pageTitle").textContent = VIEW_TITLES[view] || "Dashboard";

    if (view === "traffic") {
      currentChartRange = "60m";
      $("chartWindowTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.range === "60m"));
    } else if (view === "batches") {
      currentChartRange = "batch";
      $("chartWindowTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.range === "batch"));
    } else if (view === "alerts") {
      currentFilter = "alert";
    } else if (view === "reconcile") {
      currentFilter = "all";
    } else if (view === "matching") {
      currentBreakdown = "trips";
      $("breakdownTabs").querySelectorAll(".seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.bmode === "trips"));
    }

    pinnedHighlightIdx = null;
    activeHighlightIdx = currentTrends().highlightIdx || 0;
    renderViewDetail();
    renderChart();
    renderBreakdown();
    renderTable();
  }

  // ==================== EVENT BINDINGS ====================
  function bindEvents() {
    const isMac = /Mac|iPhone|iPad|iPod/i.test(navigator.platform || navigator.userAgent || "");
    $("kbdShortcut").textContent = isMac ? "⌘K" : "Ctrl+K";

    $("toggleSidebarBtn").addEventListener("click", () => {
      document.querySelector(".app-shell").classList.toggle("collapsed");
      setTimeout(renderChart, 50);
    });

    $("dismissPromo").addEventListener("click", () => {
      $("simCard").hidden = true;
      $("restoreSimBtn").hidden = false;
    });
    $("restoreSimBtn").addEventListener("click", () => {
      $("simCard").hidden = false;
      $("restoreSimBtn").hidden = true;
    });

    $("replaySelect").addEventListener("change", (e) => {
      currentKey = e.target.value;
      userPinnedDataset = !currentKey.startsWith("live:");
      selectedWindowStartIso = null;
      activeWindowIdx = 0;
      pinnedHighlightIdx = null;
      activeHighlightIdx = currentTrends().highlightIdx || 0;
      selectedZones.clear();
      renderAll();
      schedulePoll();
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
      } else if (e.key === "Escape" && !$("simModal").hidden) {
        e.preventDefault();
        closeModal();
      }
    });

    document.querySelectorAll(".nav-item[data-view]").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.view));
    });

    document.querySelectorAll(".kpi-dots-btn[data-jump]").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.dataset.jump));
    });

    $("backToOverviewBtn").addEventListener("click", () => switchView("dashboard"));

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
        currentChartRange = btn.dataset.range;
        pinnedHighlightIdx = null;
        activeHighlightIdx = currentTrends().highlightIdx || 0;
        renderChart();
      });
    });

    $("trendChartWrap").addEventListener("mouseleave", () => {
      if (pinnedHighlightIdx !== null) {
        activeHighlightIdx = pinnedHighlightIdx;
        updateChartHighlight(true);
      } else {
        updateChartHighlight(false);
      }
    });

    if (typeof ResizeObserver !== "undefined") {
      new ResizeObserver(() => renderChart()).observe($("trendChartWrap"));
    }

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
        currentFilter = btn.dataset.filter;
        renderTable();
      });
    });

    $("selectAllRows").addEventListener("change", (e) => {
      const visible = filteredZones();
      if (e.target.checked) {
        visible.forEach((z) => selectedZones.add(z.id));
      } else {
        visible.forEach((z) => selectedZones.delete(z.id));
      }
      renderTable();
    });

    $("bulkClearBtn").addEventListener("click", () => {
      selectedZones.clear();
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

    $("exportBtn").addEventListener("click", () => {
      const safeName = String(currentData().replayId || currentKey).replace(/[^a-zA-Z0-9_-]/g, "_");
      exportJson(currentData(), `${safeName}-dashboard.json`);
    });
    $("bulkExportBtn").addEventListener("click", () => {
      const subset = currentData().zones.filter((z) => selectedZones.has(z.id));
      const safeName = String(currentData().replayId || currentKey).replace(/[^a-zA-Z0-9_-]/g, "_");
      exportJson(subset, `${safeName}-zones-selected.json`);
    });

    $("viewAllZonesBtn").addEventListener("click", () => {
      currentFilter = "all";
      currentBorough = "ALL";
      searchQuery = "";
      $("globalSearch").value = "";
      $("boroughSelect").value = "ALL";
      renderTable();
    });

    $("prevWinBtn").addEventListener("click", () => selectWindow(activeWindowIdx - 1));
    $("nextWinBtn").addEventListener("click", () => selectWindow(activeWindowIdx + 1));

    // Modal controls
    $("openModalBtn").addEventListener("click", (e) => openModal(e.currentTarget));
    $("simActionBtn").addEventListener("click", (e) => openModal(e.currentTarget));
    $("quickAddAlertBtn").addEventListener("click", (e) => openModal(e.currentTarget));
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

    async function sendClockCommand(action, payloadObj = null) {
      if (!liveApiAvailable) {
        if (action === "speed" && payloadObj) {
          currentData().clock.speed = `${payloadObj.speed}x`;
        } else {
          currentData().clock.status = action.toUpperCase();
        }
        renderHeaderAndKpis();
        showToast(`Offline preview clock -> ${action.toUpperCase()}`);
        return;
      }
      try {
        const body = payloadObj ? JSON.stringify(payloadObj) : null;
        const r = await fetch(`/simulation/${encodeURIComponent(action)}`, {
          method: "POST",
          headers: body ? { "Content-Type": "application/json" } : {},
          body,
        });
        const j = await r.json().catch(() => ({}));
        if (r.ok) {
          showToast(`Simulation ${action}: ${j.status || "OK"}${j.speed ? ` (${j.speed}x)` : ""}`);
          await syncLiveApi({ silent: true });
        } else {
          showToast(`API (${r.status}): ${j.error?.message || "command rejected"}`);
        }
      } catch {
        showToast("Simulation API unreachable");
      }
    }

    $("clockCommands").querySelectorAll(".choice-pill").forEach((p) => {
      p.addEventListener("click", () => sendClockCommand(p.dataset.cmd));
    });

    $("speedCommands").querySelectorAll(".choice-pill").forEach((p) => {
      p.addEventListener("click", () => sendClockCommand("speed", { speed: Number(p.dataset.speed) }));
    });

    $("applySimBtn").addEventListener("click", () => {
      const d = currentData();
      if (d.isLive && liveApiAvailable) {
        showToast("Disabled on live dataset");
        return;
      }
      const zoneId = Number($("modalZoneInput").value);
      const target = d.zones.find((z) => z.id === zoneId);
      if (!target) {
        showToast("Selected zone not found in dataset");
        return;
      }
      const nowTime = d.clock.at.split(" ")[1] || "08:15";
      const tr = currentTrends();
      if (chosenScenario === "spike") {
        d.kpis.requests = (Number(d.kpis.requests) || 0) + 6;
        target.req = (Number(target.req) || 0) + 6;
        target.stage = "SPIKE";
        if (tr.requests && tr.requests.length) {
          tr.requests[Math.min(activeHighlightIdx, tr.requests.length - 1)] += 6;
        }
        d.timeline.unshift({
          winIdx: activeWindowIdx,
          time: `${nowTime}:00`, end: `${nowTime}:15`,
          title: `Spike 15s · Zone ${target.id}`,
          sub: `${target.name} · +6 burst requests (local preview)`,
          status: "live", statusText: "Preview", role: "STREAM S1", roleCls: "role-s1",
        });
      } else if (chosenScenario === "shared") {
        d.kpis.pickups = (Number(d.kpis.pickups) || 0) + 1;
        d.kpis.completed = (Number(d.kpis.completed) || 0) + 1;
        target.pickups60m = (Number(target.pickups60m) || 0) + 1;
        const sharedBucket = d.breakdowns.trips.find((x) => x.name.toLowerCase().includes("shared"));
        if (sharedBucket) sharedBucket.count += 1;
        d.timeline.unshift({
          winIdx: activeWindowIdx,
          time: `${nowTime}:00`, end: `${nowTime}:03`,
          title: `H3 Shared Match · Zone ${target.id}`,
          sub: `2 passengers matched <= 500m on RAM (local preview)`,
          status: "info", statusText: "Preview", role: "H3 RAM", roleCls: "role-h3",
        });
      } else {
        if (target.base != null && Number(target.req) <= Number(target.base)) {
          const bump = Math.floor(Number(target.base)) + 1 - Number(target.req || 0);
          target.req = Number(target.req || 0) + bump;
          d.kpis.requests = (Number(d.kpis.requests) || 0) + bump;
        }
        target.stage = "BASELINE";
        d.timeline.unshift({
          winIdx: activeWindowIdx,
          time: `${nowTime}:00`, end: `${nowTime}:00`,
          title: `Baseline Crossing · Zone ${target.id}`,
          sub: `${target.name} crossed B1 (${fmtInt(target.req)} > ${fmtFloat(target.base, 1)})`,
          status: "ok", statusText: "Preview", role: "STREAM S1", roleCls: "role-s1",
        });
      }
      renderAll();
      closeModal();
      showToast(`Applied local ${chosenScenario} preview on Zone #${target.id}`);
    });

    $("refreshBtn").addEventListener("click", async () => {
      const ok = await syncLiveApi();
      showToast(ok ? "Synced with live NYC Taxi V2 API" : "API unreachable — showing local snapshot");
    });

    $("bellBtn").addEventListener("click", () => {
      switchView("alerts");
      showToast("Filtered to active S1 alerting zones");
    });

    document.addEventListener("visibilitychange", () => {
      if (document.hidden) clearTimeout(livePollTimer);
      else if (liveApiAvailable && currentData().isLive) syncLiveApi({ silent: true });
    });
  }

  bindEvents();
  renderAll();
  syncLiveApi();
})();
