"""Đọc kết quả mô phỏng TLC từ hai kho PostgreSQL và log của phiên."""
import argparse
import json
import math
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.pipeline.stream.traffic_view import MINUTE_COUNTS
from nyc_taxi_pipeline.shared.clock import SharedClock
from nyc_taxi_pipeline.shared.windows import BUSINESS_TZ, WINDOW_SECONDS
from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp, transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, rows
from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository

WINDOW = timedelta(seconds=WINDOW_SECONDS)
NYC = ZoneInfo(BUSINESS_TZ)


def table(title, headers, records):
    print(f"\n{title}")
    data = [headers, *[["-" if v is None else str(v) for v in row] for row in records]]
    widths = [max(map(len, column)) for column in zip(*data)]
    for row in data:
        print("  ".join(value.ljust(width) for value, width in zip(row, widths)).rstrip())


def find_run(ops, analytics, replay_id):
    """Resolve both identities from the same run, including legacy TLC launches."""
    found = rows(ops, """
        SELECT scope_id, payload->>'replay_id' AS replay_id
        FROM mvp_state WHERE kind='run' AND item_key='"simulation"'
          AND (CASE WHEN %s::text IS NULL THEN payload->>'replay_id' ~ '^tlc-[0-9]{8}-[0-9]{6}(-.+)?$'
                    ELSE payload->>'replay_id'=%s END)
        -- Prior TLC ids used local time. Only a newly warming clock lacks a wall anchor.
        ORDER BY coalesce((payload->>'wall_at')::timestamptz,
                   to_timestamp(substring(payload->>'replay_id' FROM '^tlc-([0-9]{8}-[0-9]{6})') || ' +00',
                                'YYYYMMDD-HH24MISS TZH')) DESC NULLS LAST, replay_id DESC LIMIT 1
    """, (replay_id, replay_id))
    if replay_id and not found:
        # Standalone fixtures and live runs may publish without a demo clock.
        found = rows(analytics, """
            SELECT scope_id,replay_id FROM batch_runs WHERE replay_id=%s ORDER BY cutoff DESC LIMIT 1
        """, (replay_id,))
    if not found:
        raise ValueError(f"Không tìm thấy phiên {replay_id or 'TLC'}. Hãy chạy e2e hoặc chỉ định --replay-id.")
    return found[0]["scope_id"], found[0]["replay_id"]


def operations(store, section):
    def query(sql):
        return [r.values() for r in rows(store.dsn, sql, (store.replay_id,))]

    if section in ("summary", "requests"):
        table("Yêu cầu", ["Trạng thái", "Số khách", "Lượt gia hạn"], query("""
            SELECT coalesce(status,'TOTAL') AS state, count(*), coalesce(sum(extension_count),0)
            FROM ride_requests WHERE replay_id=%s GROUP BY ROLLUP(status) ORDER BY status NULLS LAST
        """))
    if section in ("summary", "trips"):
        table("Chuyến xe", ["Loại", "Tổng", "active", "completed", "cancelled"], query("""
            SELECT coalesce(m.mode,'TOTAL') AS mode, count(t.trip_id) AS total,
                count(*) FILTER (WHERE status='active') AS active,
                count(*) FILTER (WHERE status='completed') AS completed,
                count(*) FILTER (WHERE status='cancelled') AS cancelled
            FROM (VALUES ('shared'),('solo')) AS m(mode)
            LEFT JOIN trips t ON t.trip_mode=m.mode AND t.replay_id=%s
            GROUP BY ROLLUP(m.mode) ORDER BY m.mode NULLS LAST
        """))
    if section in ("summary", "matching"):
        table("Đề xuất ghép", ["Trạng thái", "Số cặp"], query("""
            SELECT coalesce(status,'TOTAL') AS state,count(*) FROM match_proposals
            WHERE replay_id=%s GROUP BY ROLLUP(status) ORDER BY status NULLS LAST
        """))
        table("Gia hạn", ["Số lần", "Số khách"], query("""
            SELECT extension_count,count(*) FROM ride_requests WHERE replay_id=%s GROUP BY 1 ORDER BY 1
        """))
    if section in ("summary", "admission"):
        decisions = rows(store.dsn, """
            SELECT payload->>'decision' AS decision,payload->>'reason' AS reason,count(*) AS total
            FROM mvp_state WHERE scope_id=%s AND kind='admission' GROUP BY 1,2 ORDER BY 1,2
        """, (store.scope_id,))
        table("Admission", ["Quyết định", "Lý do", "Sự kiện"], [r.values() for r in decisions])


def local(instant):
    return instant.astimezone(NYC).strftime("%Y-%m-%d %H:%M:%S %z")


def cutoffs(start, end):
    """Only whole 15-minute windows. Use elapsed UTC seconds through DST transitions."""
    first = math.ceil(start.timestamp() / WINDOW_SECONDS) * WINDOW_SECONDS
    for epoch in range(first + WINDOW_SECONDS, int(end.timestamp()) + 1, WINDOW_SECONDS):
        yield datetime.fromtimestamp(epoch, timezone.utc)


def reconcile(store, ends, zone):
    repo = StreamRepository(store, None)
    results = []
    issues = []
    for end in ends:
        answer = repo.read_reconciliation(store.scope_id, end - WINDOW)
        if zone is None:
            counts = answer["global"]  # A trip may finish in two zones at the same instant.
            for row in answer["rows"]:
                state = row["reconciliation_status"]
                if state == "mismatch" or (state == "pending" and counts["reconciliation_status"] != "pending"):
                    issues.append((local(end), row["zone_id"], state, row["reconciliation_reason"]))
        else:
            counts = next((r for r in answer["rows"] if r["zone_id"] == zone), {})
        results.append((local(end), counts))

    def render(label, group):
        def total(key):
            numbers = [r.get(key) for r in group]
            return "-" if None in numbers else str(sum(numbers))

        states = {r.get("reconciliation_status", "pending") for r in group}
        status = "mismatch" if "mismatch" in states else "pending" if "pending" in states else "equal"
        pairs = [total("batch_" + k) + "/" + total("stream_" + k) for k in MINUTE_COUNTS]
        return [label, *pairs, status]

    data = [render(label, [counts]) for label, counts in results]
    if results:
        data.append(render("TOTAL", [r for _, r in results]))
    area = f"vùng {zone}" if zone else "toàn hệ thống"
    table(f"Đối soát {area} (Batch/Stream)", ["Cuối cửa sổ (NYC)", "Request", "Pickup",
          "Dropoff", "Completed", "Shared", "Kết quả"], data)
    if issues:
        table("Vùng cần kiểm tra", ["Cuối cửa sổ (NYC)", "Vùng", "Kết quả", "Lý do"], issues)


def publications(store, section, start, end, zone):
    runs = rows(store.dsn, """
        SELECT cutoff,publication_status AS status,coverage->>'status' AS coverage,
               b1_status,b2_status,b3_status,round(extract(epoch FROM published_at-created_at),2) AS seconds
        FROM batch_runs WHERE scope_id=%s AND replay_id=%s ORDER BY cutoff,created_at
    """, (store.scope_id, store.replay_id))
    ends = list(cutoffs(start, end)) if start and end else sorted({b["cutoff"] for b in runs})
    if start and end and (start.timestamp() % WINDOW_SECONDS or end.timestamp() % WINDOW_SECONDS):
        print("\nCửa sổ chưa trọn 15 phút vẫn mở (pending), chưa tính vào tổng.")
    if section in ("summary", "batch"):
        data = [[local(b["cutoff"]), b["status"], b["coverage"], b["b1_status"], b["b2_status"],
                 b["b3_status"], b["seconds"]] for b in runs]
        published = {b["cutoff"] for b in runs if b["status"] == "published"}
        table(f"Batch đã công bố {len(published.intersection(ends))}/{len(ends)} cửa sổ trọn vẹn",
              ["Cutoff (NYC)", "Công bố", "Độ phủ", "B1", "B2", "B3", "Giây"], data)
    if section in ("summary", "reconcile"):
        if ends:
            reconcile(store, ends, zone)
        else:
            print("\nChưa có cửa sổ trọn vẹn để đối soát (pending).")


def worker_backlogs(directory):
    # Last logged sample can predate shutdown. Only summary.json has final SQL counts.
    samples = []
    counters = {
        **dict.fromkeys(("intake", "q2", "pickup", "dropoff"), "lag"),
        **dict.fromkeys(("outbox", "q1_s1", "q1_s2"), "pending"),
        "archive_events": "archive_raw_backlog", "archive_journal": "archive_decision_backlog",
    }
    for name, key in counters.items():
        path = directory / f"{name}.log"
        if not path.exists():
            continue
        peak = last = None
        with path.open(encoding="utf-8") as source:
            for line in source:
                if not line.startswith("{") or key not in line or not line.endswith("\n"):
                    continue
                try:
                    sample = json.loads(line)
                except json.JSONDecodeError:
                    continue  # Workers also write ordinary log messages to these files.
                if "at" in sample and key in sample:
                    last = sample[key]
                    peak = max(peak or 0, last)
        if last is not None:
            metric = "Kafka lag" if key == "lag" else "Chờ xử lý"
            samples.append((name, metric, peak, last))
    if samples:
        table("Hàng đợi theo các mẫu trong log", ["Worker", "Chỉ số", "Cao nhất", "Mẫu cuối"], samples)


def performance(directory):
    summary = directory / "summary.json"
    if summary.exists():
        info = json.loads(summary.read_text(encoding="utf-8"))
        print(f'\nToàn phiên {info["elapsed_seconds"]} giây   Worker khởi động lại {sum(info["restarts"].values())} lần')
        table("Việc còn chờ lúc dừng", list(info["backlog"]), [info["backlog"].values()])
    metrics = []
    for name in ("admission", "q1"):
        path = directory / f"{name}.jsonl"
        if not path.exists():
            continue
        count = millis = longest = 0
        lag = None
        with path.open(encoding="utf-8") as source:
            for line in source:
                if not line.endswith("\n"):
                    continue  # A worker may still be writing this record.
                batch = json.loads(line)
                count += batch["numInputRows"]
                duration = batch["durationMs"].get("triggerExecution", 0)
                millis += duration
                longest = max(longest, duration)
                for kafka in batch["kafka"]:
                    if "maxOffsetsBehindLatest" in kafka:
                        lag = max(lag or 0, int(kafka["maxOffsetsBehindLatest"]))
        metrics.append((name, count, round(count * 1000 / millis, 2) if millis else None, longest, lag))
    if metrics:
        table("Spark trong các nhịp xử lý", ["Luồng", "Dòng", "Dòng/s", "Lâu nhất (ms)", "Lag lớn nhất"], metrics)
    path = directory / "api.log"
    if path.exists():
        with path.open(encoding="utf-8") as source:
            times = Counter(math.ceil(float(line.rsplit("latency_ms=", 1)[1]))
                            for line in source if "latency_ms=" in line and line.endswith("\n"))
        if times:
            percentiles = []
            for fraction in (0.95, 0.99):
                rank = math.ceil(times.total() * fraction)
                for millis in sorted(times):
                    rank -= times[millis]
                    if rank <= 0:
                        percentiles.append(millis)
                        break
            print(f"API   {times.total()} lần gọi   p95 {percentiles[0]} ms   p99 {percentiles[1]} ms")
    if not metrics:
        print(f"Chưa có log Spark tại {directory}.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("section", nargs="?", default="summary", choices=(
        "summary", "requests", "trips", "matching", "admission", "batch", "reconcile", "performance"))
    parser.add_argument("--replay-id", help="Mặc định chọn phiên TLC mới nhất")
    parser.add_argument("--zone", type=int, help="Đối soát riêng một vùng")
    parser.add_argument("--config", type=Path, default=ROOT / "configs/parallel.example.yaml")
    args = parser.parse_args(argv)
    if args.zone is not None and (args.section != "reconcile" or args.zone < 1):
        parser.error("Dùng reconcile --zone với mã vùng dương")
    config = load_config(args.config)
    try:
        read_only = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
        with transaction(ReplayStateStore.from_config(config, "olap").dsn) as analytics:
            execute(analytics, read_only)
            with transaction(ReplayStateStore.from_config(config).dsn) as ops:
                execute(ops, read_only)
                scope, replay = find_run(ops, analytics, args.replay_id)
                source = ReplayStateStore(ops, scope, replay)
                launch = source.get("run", "launch")
                clock = source.get("run", "simulation")
                start = parse_iso_timestamp(launch["identity"]["start"]) if launch else None
                end = SharedClock(source).now() if clock else None
                print(f"Phiên {replay}   Scope {scope}")
                if clock and start:
                    phase = clock["status"]
                    if phase == "RUNNING" and clock.get("until") and end >= parse_iso_timestamp(clock["until"]):
                        phase += " (đồng hồ đã tới hạn, đang xử lý nốt dữ liệu)"
                    print(f'{phase}   {local(start)} → {local(end)}   {clock["speed"]}×')
                operations(source, args.section)
            if args.section in ("summary", "batch", "reconcile"):
                publications(ReplayStateStore(analytics, scope, replay), args.section, start, end, args.zone)
    except psycopg2.errors.UndefinedTable:
        parser.error("Kho chưa có bảng dữ liệu. Hãy chạy e2e trước.")
    except (ValueError, psycopg2.Error) as exc:
        parser.error(str(exc))
    if args.section in ("summary", "performance"):
        directory = ROOT / "output" / "runs" / replay
        performance(directory)
        if args.section == "performance":
            worker_backlogs(directory)


if __name__ == "__main__":
    if sys.platform == "win32":
        sys.stdout.reconfigure(encoding="utf-8")
    main()
