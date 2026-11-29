# Bước 2.1–2.3 và 4.1 | Mạnh | Kiểm tra phần Data Processing trên bộ mẫu (hợp đồng schema_version = 2).
# Router ba loại sự kiện có bộ test riêng: tests/test_router_v2.py.
# Batch 1 (hai baseline) có bộ test riêng: tests/test_baseline_v2.py.
#
# Đầu vào
# - Bộ mẫu theo data/fixtures/README.md, dựng ngay trong thư mục tạm của pytest:
#   vùng A = 161, phiên replay thứ Hai 2025-03-31, giờ EDT.
#
# Đầu ra
# - Stream: A có 3 request trong 08:00–08:15 và 1 request trong 08:15–08:30 dù có gửi trùng.
#
# Cách chạy
#   docker run --rm -v "$PWD":/workspace nyc-taxi-spark:dev python3 -m pytest -p no:cacheprovider tests/test_processing.py
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import router as R  # noqa: E402
from nyc_taxi_pipeline.pipeline import normalization as P  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402

ZONE_A = 161
REPLAY_ID = "fixture-demo-01"


@pytest.fixture(scope="session")
def spark():
    session = build_spark(
        "test-processing",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# 2.1 Quy tắc chung
# ---------------------------------------------------------------------------
def _prepare(spark, rows, schema="tpep_pickup_datetime string, pulocationid string"):
    return P.prepare_history_requests(spark.createDataFrame(rows, schema))


def test_window_slot_and_weekday_in_new_york_time(spark):
    rows = [
        ("2025-03-17T08:00:00.000", "161"),  # đầu khung 08:00
        ("2025-03-17T08:14:59.999", "161"),  # cuối khung 08:00
        ("2025-03-17T08:15:00.000", "161"),  # đúng 08:15 → khung sau
        ("2025-03-17T12:01:00Z", "161"),  # UTC 12:01 = 08:01 EDT
        ("2025-03-23T23:59:00", "161"),  # Chủ nhật, khung cuối ngày
    ]
    out = P.valid_requests(_prepare(spark, rows)).select(
        P.format_iso(F.col(P.WINDOW_START)).alias("ws"),
        P.format_iso(F.col(P.WINDOW_END)).alias("we"),
        P.ISO_WEEKDAY,
        P.SLOT_15M,
    ).collect()
    assert [tuple(r) for r in out] == [
        ("2025-03-17T08:00:00-04:00", "2025-03-17T08:15:00-04:00", 1, 32),
        ("2025-03-17T08:00:00-04:00", "2025-03-17T08:15:00-04:00", 1, 32),
        ("2025-03-17T08:15:00-04:00", "2025-03-17T08:30:00-04:00", 1, 33),
        ("2025-03-17T08:00:00-04:00", "2025-03-17T08:15:00-04:00", 1, 32),
        ("2025-03-23T23:45:00-04:00", "2025-03-24T00:00:00-04:00", 7, 95),
    ]


def test_reject_reasons(spark):
    rows = [
        (None, "161"),
        ("   ", "161"),
        ("not-a-time", "161"),
        ("2025-03-17T08:01:00", None),
        ("2025-03-17T08:01:00", "abc"),
        ("2025-03-17T08:01:00", "0"),
        ("2025-03-17T08:01:00", "-5"),
        ("2025-03-17T08:01:00", "99999999999"),
        ("2025-03-17T08:01:00", " 7 "),
        (None, "abc"),  # lỗi thời điểm được báo trước lỗi mã vùng
    ]
    prepared = _prepare(spark, rows)
    reasons = [r[P.REJECT_REASON] for r in prepared.collect()]
    assert reasons == [
        P.REJECT_MISSING_REQUESTED_AT,
        P.REJECT_MISSING_REQUESTED_AT,
        P.REJECT_UNPARSEABLE_REQUESTED_AT,
        P.REJECT_MISSING_ZONE_ID,
        P.REJECT_INVALID_ZONE_ID,
        P.REJECT_INVALID_ZONE_ID,
        P.REJECT_INVALID_ZONE_ID,
        P.REJECT_INVALID_ZONE_ID,
        None,
        P.REJECT_MISSING_REQUESTED_AT,
    ]
    assert prepared.filter(P.is_valid()).first()[P.PICKUP_ZONE_ID] == 7
    quality = P.collect_quality(prepared)
    assert quality["rows_total"] == 10 and quality["rows_valid"] == 1
    assert quality["rejected_invalid_pickup_zone_id"] == 4


def test_numeric_and_timestamp_source_types(spark):
    df = spark.createDataFrame(
        [("2025-03-17 08:01:00", 161.0), ("2025-03-17 08:02:00", 161.5), ("2025-03-17 08:03:00", float("nan"))],
        "s string, pulocationid double",
    ).select(F.to_timestamp("s").alias("pickup_at"), "pulocationid")
    reasons = [r[P.REJECT_REASON] for r in P.prepare_history_requests(df).collect()]
    assert reasons == [None, P.REJECT_INVALID_ZONE_ID, P.REJECT_MISSING_ZONE_ID]


def test_wrong_session_timezone_is_refused(spark):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        with pytest.raises(RuntimeError):
            _prepare(spark, [("2025-03-17T08:01:00", "161")])
    finally:
        P.configure_session(spark)


# ---------------------------------------------------------------------------
# 2.3 Spark Structured Streaming (sự kiện schema_version = 2)
# ---------------------------------------------------------------------------
def _event(event_id, requested_at, zone=ZONE_A, replay_id=REPLAY_ID, request_id=None, **over):
    body = {
        "schema_version": 2,
        "event_id": event_id,
        "replay_id": replay_id,
        "scope_id": "fixture-scope",
        "event_type": "ride_requested",
        "event_at": requested_at,
        "source_kind": "nyc_replay",
        "source_file": "hdfs://namenode/taxi/parquet/replay/part-00000.parquet",
        "request_id": request_id or f"req-{event_id}",
        "requested_at": requested_at,
        "pickup_zone_id": zone,
    }
    body.update(over)
    return json.dumps(body)


def _write_batch(directory, name, lines):
    directory.mkdir(parents=True, exist_ok=True)
    tmp = directory / f".{name}.tmp"
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.replace(tmp, directory / name)


FIXTURE_BATCHES = [
    [_event("replay#0", "2025-03-31T08:01:00-04:00"), _event("replay#1", "2025-03-31T08:05:00-04:00")],
    [
        _event("replay#2", "2025-03-31T08:14:00-04:00"),
        _event("replay#1", "2025-03-31T08:05:00-04:00"),  # gửi trùng
        "{not json",
        json.dumps(  # thiếu event_id
            {"schema_version": 2, "replay_id": REPLAY_ID, "scope_id": "fixture-scope", "event_type": "ride_requested",
             "request_id": "req-noid", "requested_at": "2025-03-31T08:03:00-04:00",
             "event_at": "2025-03-31T08:03:00-04:00", "pickup_zone_id": 161}
        ),
        _event("replay#9", "2025-03-31T08:06:00-04:00", zone=0),
        _event("other#0", "2025-03-31T08:02:00-04:00", replay_id="another-session"),
    ],
    [_event("replay#3", "2025-03-31T12:15:00Z")],  # 08:15 EDT, gửi dạng UTC
]


def _run_stream(spark, input_dir, checkpoint):
    updates = []

    def sink(rows, batch_id):
        updates.append((batch_id, rows))

    raw = R.read_jsonl_events(spark, str(input_dir))
    counts = DA.build_replay_counts(raw, REPLAY_ID)
    query = DA.start_replay_counts(counts, sink, str(checkpoint), available_now=True)
    summaries = R.wait_and_log(query, poll_seconds=1)
    return updates, summaries


def _latest(updates):
    state = {}
    for _, rows in updates:
        for r in rows:
            state[(r["replay_id"], r["zone_id"], r[P.WINDOW_START], r[P.WINDOW_END])] = r["request_count"]
    return state


def test_stream_fixture_counts_with_duplicate_and_bad_events(spark, tmp_path):
    for i, batch in enumerate(FIXTURE_BATCHES):
        _write_batch(tmp_path / "events", f"batch-{i}.jsonl", batch)
    updates, summaries = _run_stream(spark, tmp_path / "events", tmp_path / "checkpoint")

    assert _latest(updates) == {
        (REPLAY_ID, ZONE_A, "2025-03-31T08:00:00-04:00", "2025-03-31T08:15:00-04:00"): 3,
        (REPLAY_ID, ZONE_A, "2025-03-31T08:15:00-04:00", "2025-03-31T08:30:00-04:00"): 1,
    }
    # Lô đầu thấy 2 request, lô sau gửi tổng mới là 3 (không phải +1).
    first_window = [
        r["request_count"] for _, rows in updates for r in rows if r[P.WINDOW_START] == "2025-03-31T08:00:00-04:00"
    ]
    assert first_window == [2, 3]

    totals = R.total_quality(summaries)
    assert totals["rows_received"] == 9
    assert totals["rows_valid"] == 5  # gồm cả lần gửi trùng, bị khử ở bước sau
    assert totals["duplicates_dropped"] == 1
    assert totals["rows_other_replay"] == 1
    assert totals["rejected_malformed_event"] == 1
    assert totals["rejected_missing_event_id"] == 1
    assert totals["rejected_invalid_pickup_zone_id"] == 1


def test_stream_restart_reuses_checkpoint(spark, tmp_path):
    events = tmp_path / "events"
    for i, batch in enumerate(FIXTURE_BATCHES):
        _write_batch(events, f"batch-{i}.jsonl", batch)
    _run_stream(spark, events, tmp_path / "checkpoint")

    # Khởi động lại cùng checkpoint: một sự kiện cũ bị gửi lại, một sự kiện mới đến.
    _write_batch(
        events,
        "batch-3.jsonl",
        [_event("replay#0", "2025-03-31T08:01:00-04:00"), _event("replay#4", "2025-03-31T08:10:00-04:00")],
    )
    updates, summaries = _run_stream(spark, events, tmp_path / "checkpoint")
    assert _latest(updates) == {
        (REPLAY_ID, ZONE_A, "2025-03-31T08:00:00-04:00", "2025-03-31T08:15:00-04:00"): 4,
    }
    assert R.total_quality(summaries)["duplicates_dropped"] == 1


def test_progress_summary_ignores_no_data_batches():
    op = {"operatorName": "dedupe", "numRowsDroppedByWatermark": 5, "customMetrics": {"numDroppedDuplicateRows": 7}}
    with_data = R.summarize_progress({"batchId": 1, "numInputRows": 12, "stateOperators": [op]})
    no_data = R.summarize_progress({"batchId": 2, "numInputRows": 0, "stateOperators": [op]})
    assert (with_data["duplicates_dropped"], with_data["late_rows_dropped"]) == (7, 5)
    assert (no_data["duplicates_dropped"], no_data["late_rows_dropped"]) == (0, 0)


def test_batch_and_stream_share_window_rules(spark):
    """Cùng một request cho cùng window_start/slot dù đi qua Parquet hay JSON Kafka."""
    batch_df = P.valid_requests(_prepare(spark, [("2025-03-31T08:15:00.000", "161")]))
    stream_df = DA.build_replay_counts(
        spark.createDataFrame([Row(value=_event("e", "2025-03-31T08:15:00-04:00"))]), REPLAY_ID
    )
    b = batch_df.select(P.format_iso(F.col(P.WINDOW_START))).first()[0]
    s = stream_df.select(P.format_iso(F.col(P.WINDOW_START))).first()[0]
    assert b == s == "2025-03-31T08:15:00-04:00"
