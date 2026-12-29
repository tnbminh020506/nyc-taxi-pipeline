"""Chấm điểm và viết báo cáo cho ``load_pipeline.py``.

Tiêu chí đúng (FAIL cứng): đối soát Batch/Stream ``equal`` mọi cửa sổ, request đã chấp nhận bằng số đã phát, mọi request
có trạng thái hợp lệ, không request nào thuộc hai trip, có ít nhất một chuyến shared, 0 HTTP 5xx, 0 lần khởi động lại
(trừ ``chaos``), lag về 0 trong 5 phút sau khi ngừng bơm. Thông lượng và soak chỉ là WARN (``--strict-throughput`` biến
WARN thông lượng thành FAIL).
"""
from __future__ import annotations

import json
import re
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

LOG_LINE = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ .*?"(GET|POST) (\S+) [^"]*" (\d{3}) latency_ms=([\d.]+)')
VALID_STATUS = {"waiting", "reserved", "awaiting_extension", "matched", "solo", "completed", "cancelled"}
STAGES = ("admission", "intake", "q2_state", "s1", "s2", "state_outbox", "archive")


def percentile(values: Sequence[float], q: float) -> Optional[float]:
    ordered = sorted(values)
    if not ordered:
        return None
    return ordered[min(len(ordered) - 1, int(-(-q * len(ordered) // 1)) - 1)]


def slope(points: Sequence[Tuple[float, float]]) -> Optional[float]:
    """Độ dốc bình phương tối thiểu (đơn vị y trên giây)."""
    if len(points) < 3:
        return None
    n = len(points)
    mean_x = sum(x for x, _ in points) / n
    mean_y = sum(y for _, y in points) / n
    denominator = sum((x - mean_x) ** 2 for x, _ in points)
    return None if denominator == 0 else sum((x - mean_x) * (y - mean_y) for x, y in points) / denominator


def backlog(sample: Dict[str, Any]) -> Dict[str, Optional[int]]:
    receipts = sample.get("receipts") or {}
    accepted = sample.get("accepted_end")

    def diff(a, b):
        return None if a is None or b is None else max(0, a - b)

    return {
        "admission": diff(sample.get("raw_end"), sample.get("admission_decisions")),
        "intake": sample.get("lag_intake"),
        "q2_state": sample.get("lag_q2_state"),
        "s1": diff(accepted, receipts.get("s1", 0)),
        "s2": diff(accepted, receipts.get("s2", 0)),
        "state_outbox": sample.get("state_outbox_pending"),
        "archive": sample.get("lag_archive_events"),
    }


def total_backlog(sample: Dict[str, Any]) -> Optional[int]:
    values = [v for v in backlog(sample).values() if v is not None]
    return sum(values) if values else None


def parse_api_log(path: Path) -> List[Tuple[float, str, int, float]]:
    rows = []
    if not path.exists():
        return rows
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        match = LOG_LINE.match(line)
        if match:
            when = datetime.strptime(match.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
            rows.append((when, match.group(2) + " " + match.group(3).split("?")[0], int(match.group(4)), float(match.group(5))))
    return rows


def in_window(rows, begin, end):
    return [r for r in rows if begin <= r[0] < end]


def step_table(steps, timeline, samples, api_rows) -> List[Dict[str, Any]]:
    table = []
    for index, item in enumerate(timeline["steps"]):
        begin, end = item["begin"], item["end"]
        inside = [s for s in samples if begin <= s["t"] <= end + 5]
        entry: Dict[str, Any] = {"rate": item["rate"], "samples": len(inside)}
        if len(inside) >= 2:
            first, last = inside[0], inside[-1]
            span = max(last["t"] - first["t"], 1e-6)

            def rate_of(getter):
                known = [(s["t"], getter(s)) for s in inside if getter(s) is not None]
                if len(known) < 2 or known[-1][0] == known[0][0]:
                    return None
                return (known[-1][1] - known[0][1]) / (known[-1][0] - known[0][0])

            entry["raw_events_per_s"] = rate_of(lambda s: s.get("raw_end"))
            entry["requests_registered_per_s"] = rate_of(lambda s: s.get("requests_registered"))
            entry["admission_per_s"] = rate_of(lambda s: s.get("admission_decisions"))
            entry["s1_per_s"] = rate_of(lambda s: (s.get("receipts") or {}).get("s1"))
            entry["s2_per_s"] = rate_of(lambda s: (s.get("receipts") or {}).get("s2"))
            entry["backlog_end"] = backlog(last)
            entry["backlog_total_end"] = total_backlog(last)
            tail = [(s["t"], total_backlog(s)) for s in inside if s["t"] >= end - 120 and total_backlog(s) is not None]
            entry["backlog_slope_last_2min"] = slope(tail)
            entry["worker_records_per_s"] = {
                role: sum(s["workers"].get(role, {}).get("records_per_second", 0) or s["workers"].get(role, {}).get("decisions_per_second", 0) or 0
                          for s in inside) / max(1, len(inside)) for role in ("q2", "outbox", "pickup", "dropoff", "customer")}
            roles: Dict[str, Dict[str, float]] = {}
            for s in inside:
                for role, usage in (s.get("processes") or {}).items():
                    slot = roles.setdefault(role, {"rss": [], "cpu": []})
                    slot["rss"].append(usage["rss_mb"])
                    if usage.get("cpu_pct") is not None:
                        slot["cpu"].append(usage["cpu_pct"])
            entry["process_mean"] = {role: {"rss_mb": round(sum(v["rss"]) / len(v["rss"])),
                                            "cpu_pct": round(sum(v["cpu"]) / len(v["cpu"])) if v["cpu"] else None}
                                     for role, v in roles.items()}
            entry["container_mem_mb_max"] = max((s.get("container_mem_mb") or 0 for s in inside), default=None)
            entry["request_status_end"] = last.get("request_status")
        calls = in_window(api_rows, begin, end)
        latencies = [c[3] for c in calls]
        entry["api"] = {"calls": len(calls), "p50_ms": percentile(latencies, 0.5), "p95_ms": percentile(latencies, 0.95),
                        "p99_ms": percentile(latencies, 0.99), "http_5xx": sum(1 for c in calls if c[2] >= 500)}
        total = entry.get("backlog_slope_last_2min")
        entry["sustainable"] = None if total is None else total <= max(5.0, 0.02 * item["rate"])
        entry["first_bottleneck"] = None
        if entry.get("backlog_end"):
            worst = max(((k, v) for k, v in entry["backlog_end"].items() if v is not None), key=lambda kv: kv[1], default=None)
            entry["first_bottleneck"] = worst[0] if worst and worst[1] > 50 else None
        table.append(entry)
    return table


def score_and_write(args, steps, out_dir: Path, tag: str, info, outcome) -> int:
    import os

    from helpers import dispatch_invariants, sql_rows
    from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore
    from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository

    oltp = os.environ.get("POSTGRES_OLTP_DSN", "postgresql://postgres:postgres@postgres:5432/nyc_taxi")
    olap = os.environ.get("POSTGRES_OLAP_DSN", "postgresql://postgres:postgres@analytics:5432/taxi_analytics")
    timeline, samples, run_dir = outcome["timeline"], outcome["samples"], outcome["run_dir"]
    api_rows = parse_api_log(run_dir / "api.log")
    summary_path = run_dir / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.exists() else {}
    checks: List[Dict[str, Any]] = []

    def check(name: str, status: str, detail: Any, kind: str = "correctness") -> None:
        checks.append({"name": name, "kind": kind, "status": status, "detail": detail})

    # ---- Đúng -----------------------------------------------------------------------------------
    finished = timeline.get("supervisor_returncode") == 0
    check("Supervisor kết thúc sạch (mã 0)", "PASS" if finished else "FAIL",
          {"returncode": timeline.get("supervisor_returncode"), "drain_timeout": "drain_timeout" in timeline})
    try:
        offered = int(info["rows"]["replay_rows"])
        done = sql_rows(oltp, "SELECT payload->>'request_count' AS n FROM mvp_state WHERE scope_id=%s AND kind='run' "
                              "AND item_key='\"replay_done\"'", (tag,))
        sent = timeline.get("sent") if info.get("direct") else (int(done[0]["n"]) if done else None)
        accepted = sql_rows(oltp, """SELECT count(*) AS n FROM mvp_state WHERE scope_id=%s AND kind='admission'
            AND payload->>'decision'='accepted' AND payload->'accepted_payload'->>'event_type'='ride_requested'""", (tag,))[0]["n"]
        registered = sql_rows(oltp, "SELECT count(*) AS n FROM ride_requests WHERE replay_id=%s", (tag,))[0]["n"]
        check("Nguồn tải phát hết số request đã đặt", "PASS" if sent == offered else "FAIL",
              {"offered": offered, "sent": sent, "accepted_so_far": accepted, "direct": bool(info.get("direct")),
               "feeder_max_behind_s": timeline.get("feeder_max_behind_s"), "feeder_error": timeline.get("feeder_error")})
        expected = sent if sent is not None else accepted
        check("Request đã chấp nhận = số đã phát = số vào OLTP", "PASS" if accepted == registered == expected else "FAIL",
              {"sent": sent, "accepted": accepted, "registered_in_oltp": registered})
        statuses = {r["status"]: r["n"] for r in sql_rows(oltp, "SELECT status, count(*) AS n FROM ride_requests WHERE replay_id=%s GROUP BY status", (tag,))}
        check("Mọi request có trạng thái hợp lệ", "PASS" if set(statuses) <= VALID_STATUS else "FAIL", statuses)
        problems = dispatch_invariants(oltp, tag)
        check("Không request nào thuộc hai trip; trip shared đúng 2 thành viên; mỗi trip một outbox",
              "PASS" if not problems else "FAIL", problems[:5] or "đạt")
        trips = {r["trip_mode"]: r["n"] for r in sql_rows(oltp, "SELECT trip_mode, count(*) AS n FROM trips WHERE replay_id=%s GROUP BY trip_mode", (tag,))}
        check("Có ít nhất một chuyến shared", "PASS" if trips.get("shared", 0) > 0 else "FAIL", trips)
    except Exception as error:  # noqa: BLE001
        check("Đọc kho OLTP", "FAIL", repr(error)[:200])
    try:
        store = ReplayStateStore(olap, tag, tag)
        store.role = "olap"
        repo = StreamRepository(store, None)
        cutoffs = [r["cutoff"] for r in sql_rows(olap, """SELECT DISTINCT cutoff FROM batch_runs
            WHERE scope_id=%s AND replay_id=%s AND publication_status='published' ORDER BY cutoff""", (tag, tag))]
        counts: Dict[str, int] = {}
        bad = []
        for cutoff in cutoffs:
            answer = repo.read_reconciliation(tag, cutoff - timedelta(minutes=15))
            counts[answer["reconciliation_status"]] = counts.get(answer["reconciliation_status"], 0) + 1
            if answer["reconciliation_status"] != "equal":
                bad.append({"window": (cutoff - timedelta(minutes=15)).isoformat(), "status": answer["reconciliation_status"]})
        check("Đối soát Batch/Stream equal mọi cửa sổ đã công bố", "PASS" if cutoffs and not bad else "FAIL",
              {"windows": len(cutoffs), "by_status": counts, "not_equal": bad[:5]})
    except Exception as error:  # noqa: BLE001
        check("Đối soát Batch/Stream", "FAIL", repr(error)[:200])
    # Từ 1586f5c, spike chỉ đếm event đến trước khi đồng hồ chốt bucket của nó (BUG-21): ghi lại độ phủ để thấy khi S1 trễ.
    try:
        import psycopg2

        with psycopg2.connect(olap) as conn, conn.cursor() as cur:
            cur.execute("SELECT COALESCE(sum(requests), 0) FROM q1_spike_bucket WHERE scope_id = %s", (tag,))
            spike_total = int(cur.fetchone()[0])
            cur.execute("SELECT COALESCE(sum(request_count), 0) FROM stream_window_counts WHERE scope_id = %s", (tag,))
            window_total = int(cur.fetchone()[0])
        coverage = round(spike_total / window_total, 4) if window_total else None
        check("Bucket spike phủ đủ request của đếm 15 phút (S1 không trễ so với đồng hồ chốt)",
              "PASS" if coverage is not None and coverage >= 0.99 else "WARN",
              {"q1_spike_bucket": spike_total, "stream_window_counts": window_total, "coverage": coverage}, kind="throughput")
    except Exception as error:  # noqa: BLE001
        check("Bucket spike phủ đủ request của đếm 15 phút", "WARN", repr(error)[:200], kind="throughput")
    five_xx = [r for r in api_rows if r[2] >= 500]
    check("0 HTTP 5xx", "PASS" if not five_xx else "FAIL", {"api_calls": len(api_rows), "5xx": len(five_xx)})
    restarts = dict(summary.get("restarts") or {})
    if not restarts:
        # summary.json chỉ có khi supervisor tự kết thúc; nếu bị dừng giữa chừng thì đếm từ log
        for path in (run_dir / "supervisor.log", out_dir / "supervisor.out"):
            if path.exists():
                for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
                    if "restarting from saved progress" in line and " exited with status " in line:
                        name = line.split("scripts.parallel_runtime", 1)[-1].split(" exited", 1)[0].strip()
                        restarts[name] = restarts.get(name, 0) + 1
                break
    if args.profile == "chaos":
        check("Worker bị kill được khởi động lại", "PASS" if restarts else "FAIL", restarts)
    else:
        check("0 lần khởi động lại worker", "PASS" if not restarts else "FAIL", restarts)
    # lag về 0 sau khi ngừng bơm
    after = [s for s in samples if s["t"] >= timeline["data_end"]]
    drained_at = next((s["t"] for s in after if (total_backlog(s) or 0) <= 5), None)
    drain_seconds = None if drained_at is None else max(0.0, drained_at - timeline["data_end"])
    check("Lag về 0 trong ≤ 5 phút sau khi ngừng bơm", "PASS" if drain_seconds is not None and drain_seconds <= 300 else "FAIL",
          {"drain_seconds": drain_seconds, "backlog_total_at_stop": total_backlog(after[0]) if after else None})

    # ---- Thông lượng ------------------------------------------------------------------------------
    table = step_table(steps, timeline, samples, api_rows)
    sustainable = [t["rate"] for t in table if t["sustainable"]]
    maximum = max(sustainable) if sustainable else 0
    top = max((t["rate"] for t in table), default=0)
    first_bad = next((t for t in table if t["sustainable"] is False), None)
    check("Mức bền vững tối đa (lag không tăng trong 2 phút cuối của bậc)", "PASS" if maximum >= top else "WARN",
          {"max_sustainable_req_per_s": maximum, "offered_max": top,
           "first_bottleneck_at_first_unsustainable_step": first_bad and first_bad["first_bottleneck"],
           "api_p95_ms_by_step": {str(t["rate"]): t["api"]["p95_ms"] for t in table}}, kind="throughput")
    if args.strict_throughput:
        for item in checks:
            if item["kind"] == "throughput" and item["status"] == "WARN":
                item["status"] = "FAIL"

    # ---- Soak -------------------------------------------------------------------------------------
    if args.profile == "soak" and samples:
        hold = next((s for s in timeline["steps"][-1:]), None)
        points = [s for s in samples if hold and hold["begin"] <= s["t"] <= hold["end"]]
        for role in ("q2", "api"):
            series = [(s["t"], (s.get("processes") or {}).get(role, {}).get("rss_mb")) for s in points]
            series = [(t, v) for t, v in series if v is not None]
            per_hour = None if slope(series) is None else slope(series) * 3600
            check(f"Độ dốc RSS của {role} (MB/giờ)", "PASS" if per_hour is not None and per_hour < 50 else "WARN",
                  {"mb_per_hour": per_hour}, kind="soak")
        if hold:
            early = [c[3] for c in in_window(api_rows, hold["begin"], hold["begin"] + 600)]
            late = [c[3] for c in in_window(api_rows, hold["end"] - 600, hold["end"])]
            ratio = (percentile(late, 0.95) / percentile(early, 0.95)) if early and late and percentile(early, 0.95) else None
            check("p95 API đầu phiên so với cuối phiên", "PASS" if ratio is not None and ratio < 1.5 else "WARN",
                  {"early_p95_ms": percentile(early, 0.95), "late_p95_ms": percentile(late, 0.95), "ratio": ratio}, kind="soak")
        seconds = [b["seconds"] for b in summary.get("batches", []) if b.get("seconds") is not None]
        if len(seconds) >= 6:
            third = len(seconds) // 3
            ratio = (sum(seconds[-third:]) / third) / max(sum(seconds[:third]) / third, 1e-9)
            limit = 1.5
            check("Thời gian Batch tăng theo số cửa sổ", "PASS" if ratio <= limit else "WARN",
                  {"last_third_over_first_third": ratio, "limit": limit, "windows": len(seconds)}, kind="soak")

    result = {"tag": tag, "profile": args.profile, "steps": [{"rate": r, "seconds": s} for r, s in steps],
              "rows": info["rows"], "timeline": timeline, "checks": checks, "step_table": table,
              "summary_restarts": restarts, "container_mem_mb_max": max((s.get("container_mem_mb") or 0 for s in samples), default=None)}
    (out_dir / "result.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
    logs = out_dir / "logs"
    logs.mkdir(exist_ok=True)
    for path in run_dir.glob("*"):
        if path.is_file() and path.stat().st_size < 200 * 1024 * 1024:
            shutil.copy2(path, logs / path.name)
    (out_dir / "report.md").write_text(render(result), encoding="utf-8")
    failed = [c for c in checks if c["status"] == "FAIL"]
    print(render(result))
    return 1 if failed else 0


def fmt(value, digits=0):
    if value is None:
        return "—"
    return f"{value:,.{digits}f}" if isinstance(value, (int, float)) else str(value)


def render(result: Dict[str, Any]) -> str:
    lines = [f"# Kết quả tải · {result['profile']} · {result['tag']}", "",
             f"{result['rows']['replay_rows']:,} chuyến, {len(result['steps'])} bậc, RAM container lớn nhất "
             f"{fmt(result['container_mem_mb_max'])} MB.", "", "## Tiêu chí", "", "| Tiêu chí | Nhóm | Kết quả | Chi tiết |",
             "| --- | --- | --- | --- |"]
    for c in result["checks"]:
        detail = json.dumps(c["detail"], ensure_ascii=False, default=str)
        lines.append(f"| {c['name']} | {c['kind']} | **{c['status']}** | `{detail[:220]}` |")
    lines += ["", "## Bậc tải", "",
              "| req/s đặt | req/s vào OLTP | backlog cuối bậc | chặng tồn nhiều nhất | admission/s | s1/s | s2/s | q2 rec/s | API p95 (ms) | RAM container (MB) | Bền vững |",
              "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    for t in result["step_table"]:
        lines.append("| {rate} | {reg} | {back} | {neck} | {adm} | {s1} | {s2} | {q2} | {p95} | {mem} | {ok} |".format(
            rate=fmt(t["rate"]), reg=fmt(t.get("requests_registered_per_s"), 1), back=fmt(t.get("backlog_total_end")),
            neck=t.get("first_bottleneck") or "—", adm=fmt(t.get("admission_per_s")), s1=fmt(t.get("s1_per_s")),
            s2=fmt(t.get("s2_per_s")), q2=fmt((t.get("worker_records_per_s") or {}).get("q2"), 1),
            p95=fmt(t["api"]["p95_ms"]), mem=fmt(t.get("container_mem_mb_max")),
            ok={True: "có", False: "không", None: "?"}[t.get("sustainable")]))
    lines += ["", "## CPU và RAM trung bình theo bậc (MB, % của một lõi)", ""]
    for t in result["step_table"]:
        parts = ", ".join(f"{role} {v['rss_mb']} MB/{fmt(v['cpu_pct'])}%" for role, v in sorted((t.get('process_mean') or {}).items()))
        lines.append(f"- {t['rate']} req/s: {parts}")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    print(__doc__)
