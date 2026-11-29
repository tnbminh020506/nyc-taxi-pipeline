# 2.1 | Mạnh | Kiểm tra chuẩn hóa và router ba loại sự kiện (schema_version = 2).
#
# Dữ liệu dựng ngay trong test bằng chuỗi JSON, không phụ thuộc file ngoài.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_router_v2.py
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

from nyc_taxi_pipeline.pipeline import normalization as P  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import router as R  # noqa: E402
from nyc_taxi_pipeline.shared import events as E  # noqa: E402
from nyc_taxi_pipeline.shared import windows as W  # noqa: E402

REPLAY = "demo-01"
SCOPE = "scope-demo-01"


@pytest.fixture(scope="session")
def spark():
    session = build_spark(
        "test-router-v2",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Dựng sự kiện
# ---------------------------------------------------------------------------
def ride(event_id, request_id, at, zone=161, **over):
    body = {
        "schema_version": 2, "event_id": event_id, "replay_id": REPLAY, "scope_id": SCOPE,
        "event_type": "ride_requested", "event_at": at, "source_kind": "nyc_replay",
        "source_file": "replay.parquet", "source_record_id": f"rec-{request_id}",
        "request_id": request_id, "requested_at": at, "pickup_zone_id": zone, "dropoff_zone_id": 230,
        "pickup_lat": 40.75, "pickup_lon": -73.99, "dropoff_lat": 40.76, "dropoff_lon": -73.98,
        "source_duration_seconds": 600, "coordinates_simulated": True,
    }
    body.update(over)
    return json.dumps(body)


def pickup(event_id, trip_id, request_ids, at, mode=None, zone=161, **over):
    body = {
        "schema_version": 2, "event_id": event_id, "replay_id": REPLAY, "scope_id": SCOPE,
        "event_type": "pickup_completed", "event_at": at, "source_kind": "dispatch",
        "trip_id": trip_id, "request_ids": request_ids, "picked_up_at": at, "pickup_zone_id": zone,
        "pickup_lat": 40.75, "pickup_lon": -73.99,
        "trip_mode": mode or ("solo" if len(request_ids) == 1 else "shared"), "outbox_id": f"ob-{trip_id}",
    }
    body.update(over)
    return json.dumps(body)


def dropoff(event_id, trip_id, request_id, at, zone=230, **over):
    body = {
        "schema_version": 2, "event_id": event_id, "replay_id": REPLAY, "scope_id": SCOPE,
        "event_type": "dropoff_completed", "event_at": at, "source_kind": "dispatch",
        "trip_id": trip_id, "request_id": request_id, "completed_at": at, "dropoff_zone_id": zone,
        "dropoff_lat": 40.76, "dropoff_lon": -73.98, "scheduled_event_id": f"sch-{trip_id}-{request_id}",
    }
    body.update(over)
    return json.dumps(body)


def static_raw(spark, lines):
    return spark.createDataFrame([Row(value=line) for line in lines])


def route(spark, lines, replay_id=REPLAY):
    return R.route_events(static_raw(spark, lines), replay_id)


def reasons(routed):
    return [r[P.REJECT_REASON] for r in routed.rejected.collect()]


# ---------------------------------------------------------------------------
# 1. Mốc biên và bucket
# ---------------------------------------------------------------------------
def test_request_window_boundaries_and_utc_offset(spark):
    lines = [
        ride("e1", "r1", "2025-03-31T08:14:59.999-04:00"),  # cuối khung 08:00
        ride("e2", "r2", "2025-03-31T08:15:00-04:00"),  # đúng 08:15 → khung sau
        ride("e3", "r3", "2025-03-31T12:15:00+00:00"),  # 12:15 UTC = 08:15 EDT
        ride("e4", "r4", "2025-03-31T12:01:00Z"),  # 08:01 EDT
    ]
    counts = DA.count_requests(route(spark, lines).requests)
    out = {
        (r[P.WINDOW_START], r[DA.REQUEST_COUNT])
        for r in counts.select(P.format_iso(F.col(P.WINDOW_START)).alias(P.WINDOW_START), DA.REQUEST_COUNT).collect()
    }
    assert out == {("2025-03-31T08:00:00-04:00", 2), ("2025-03-31T08:15:00-04:00", 2)}
    assert counts.columns == list(DA.OUTPUT_COLUMNS) == [
        "replay_id", "scope_id", "zone_id", "window_start", "window_end", "request_count",
    ]


def test_15s_minute_and_business_date_buckets(spark):
    rows = [
        ("2025-03-31T09:00:59.999-04:00",),  # phút 09:00, bucket 15s 09:00:45
        ("2025-03-31T09:01:00-04:00",),  # đúng 09:01:00 → phút 09:01, bucket 15s 09:01:00
        ("2025-03-31T09:01:14.999-04:00",),  # vẫn bucket 09:01:00
        ("2025-03-31T09:01:15-04:00",),  # bucket 15s kế tiếp
        ("2025-04-01T03:30:00Z",),  # 23:30 ngày 31/03 giờ New York
        ("2025-04-01T04:00:00Z",),  # 00:00 ngày 01/04 giờ New York
    ]
    df = spark.createDataFrame(rows, "s string").select(F.to_timestamp("s").alias("ts"))
    W.ensure_business_timezone(spark)
    df = W.add_interval_columns(df, "ts", W.SPIKE_INTERVAL_SECONDS, "b15_start", "b15_end")
    df = W.add_interval_columns(df, "ts", W.MINUTE_BUCKET_SECONDS, "min_start", "min_end")
    df = W.add_business_date(df, "ts")
    out = [
        tuple(r)
        for r in df.select(
            F.date_format("b15_start", "HH:mm:ss"),
            F.date_format("b15_end", "HH:mm:ss"),
            F.date_format("min_start", "HH:mm"),
            F.date_format("min_end", "HH:mm"),
            F.col("business_date").cast("string"),
        ).collect()
    ]
    assert out[0] == ("09:00:45", "09:01:00", "09:00", "09:01", "2025-03-31")
    assert out[1] == ("09:01:00", "09:01:15", "09:01", "09:02", "2025-03-31")
    assert out[2] == ("09:01:00", "09:01:15", "09:01", "09:02", "2025-03-31")
    assert out[3] == ("09:01:15", "09:01:30", "09:01", "09:02", "2025-03-31")
    assert out[4][4] == "2025-03-31" and out[5][4] == "2025-04-01"


def test_interval_length_is_a_parameter(spark):
    df = spark.createDataFrame([("2025-03-31T08:07:29-04:00",)], "s string").select(F.to_timestamp("s").alias("ts"))
    out = df.select(F.date_format(W.interval_struct(F.col("ts"), 300).start, "HH:mm:ss")).first()[0]
    assert out == "08:05:00"
    for bad in (0, -5, 1.5, "15"):
        with pytest.raises(ValueError):
            W.interval_struct(F.col("ts"), bad)


# ---------------------------------------------------------------------------
# 2. Khử trùng hai tầng
# ---------------------------------------------------------------------------
def test_resend_same_event_id_and_same_request_id_count_once(spark):
    lines = [
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),  # gửi lại cùng event_id
        ride("e2", "r1", "2025-03-31T08:01:00-04:00"),  # event_id khác, cùng request_id
        ride("e3", "r2", "2025-03-31T08:02:00-04:00"),
    ]
    routed = route(spark, lines)
    assert sorted(r.request_id for r in routed.requests.collect()) == ["r1", "r2"]
    assert routed.rejected.count() == 0


# ---------------------------------------------------------------------------
# 3. Định tuyến theo loại
# ---------------------------------------------------------------------------
def test_pickup_and_dropoff_do_not_increase_request_count(spark):
    lines = [
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),
        pickup("p1", "t1", ["r1"], "2025-03-31T08:03:00-04:00"),
        dropoff("d1", "t1", "r1", "2025-03-31T08:10:00-04:00"),
    ]
    routed = route(spark, lines)
    assert [r.request_id for r in routed.requests.collect()] == ["r1"]
    assert [r.trip_id for r in routed.pickups.collect()] == ["t1"]
    assert [r.request_id for r in routed.dropoffs.collect()] == ["r1"]
    assert routed.rejected.count() == 0
    counts = DA.count_requests(routed.requests).collect()
    assert [r[DA.REQUEST_COUNT] for r in counts] == [1]


def test_dropoff_before_pickup_is_kept_and_no_trip_is_created(spark):
    lines = [dropoff("d1", "t1", "r1", "2025-03-31T08:10:00-04:00")]  # pickup chưa đến
    routed = route(spark, lines)
    assert routed.dropoffs.count() == 1
    assert routed.pickups.count() == 0 and routed.requests.count() == 0 and routed.rejected.count() == 0


def test_pickup_dedupe_by_trip_and_dropoff_by_trip_request(spark):
    lines = [
        pickup("p1", "t1", ["r1", "r2"], "2025-03-31T08:03:00-04:00"),
        pickup("p2", "t1", ["r1", "r2"], "2025-03-31T08:03:00-04:00"),  # cùng trip, event_id khác
        dropoff("d1", "t1", "r1", "2025-03-31T08:10:00-04:00"),
        dropoff("d2", "t1", "r1", "2025-03-31T08:10:00-04:00"),  # cùng (trip, request)
        dropoff("d3", "t1", "r2", "2025-03-31T08:10:00-04:00"),  # request khác: giữ
    ]
    routed = route(spark, lines)
    assert routed.pickups.count() == 1
    assert sorted(r.request_id for r in routed.dropoffs.collect()) == ["r1", "r2"]


# ---------------------------------------------------------------------------
# 4. demand_valid và match_eligible
# ---------------------------------------------------------------------------
def test_bad_coordinates_keep_demand_but_not_match(spark):
    lines = [
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),
        ride("e2", "r2", "2025-03-31T08:02:00-04:00", pickup_lat=91.0),
        ride("e3", "r3", "2025-03-31T08:03:00-04:00", dropoff_lon=-200.0),
        ride("e4", "r4", "2025-03-31T08:04:00-04:00", pickup_lat=None),
        ride("e5", "r5", "2025-03-31T08:05:00-04:00", source_duration_seconds=-1),
        ride("e6", "r6", "2025-03-31T08:06:00-04:00", source_duration_seconds=None),
        ride("e7", "r7", "2025-03-31T08:07:00-04:00", dropoff_zone_id="abc"),
        ride("e8", "r8", "2025-03-31T08:08:00-04:00", dropoff_zone_id=None),
    ]
    routed = route(spark, lines)
    by_id = {r.request_id: r for r in routed.requests.collect()}
    assert len(by_id) == 8  # không request nào mất nhu cầu
    assert by_id["r1"][P.MATCH_ELIGIBLE] is True and by_id["r1"][P.MATCH_INELIGIBLE_REASON] is None
    expected = {
        "r2": "invalid_pickup_coordinates",
        "r3": "invalid_dropoff_coordinates",
        "r4": "missing_pickup_coordinates",
        "r5": "negative_source_duration",
        "r6": "missing_source_duration",
        "r7": "invalid_dropoff_zone_id",
        "r8": "missing_dropoff_zone_id",
    }
    for rid, why in expected.items():
        assert by_id[rid][P.MATCH_ELIGIBLE] is False, rid
        assert by_id[rid][P.MATCH_INELIGIBLE_REASON] == why, rid
    assert routed.rejected.count() == 0
    assert sum(r[DA.REQUEST_COUNT] for r in DA.count_requests(routed.requests).collect()) == 8


def test_request_missing_or_bad_core_fields_is_rejected(spark):
    lines = [
        ride("e1", "r1", "2025-03-31T08:01:00-04:00", pickup_zone_id=None),
        ride("e2", "r2", "2025-03-31T08:02:00-04:00", pickup_zone_id="abc"),
        ride("e3", "r3", "2025-03-31T08:03:00-04:00", pickup_zone_id=0),
        ride("e4", None, "2025-03-31T08:04:00-04:00"),
        ride("e5", "r5", "2025-03-31T08:05:00-04:00", requested_at=None),
        ride("e6", "r6", "2025-03-31T08:06:00-04:00", requested_at="not-a-time+04:00"),
    ]
    routed = route(spark, lines)
    assert routed.requests.count() == 0
    got = {r.event_id: r[P.REJECT_REASON] for r in routed.rejected.collect()}
    assert got == {
        "e1": "missing_pickup_zone_id",
        "e2": "invalid_pickup_zone_id",
        "e3": "invalid_pickup_zone_id",
        "e4": "missing_request_id",
        "e5": "missing_requested_at",
        "e6": "missing_timezone_offset",  # chuỗi không phải ISO có giờ:phút nên không có offset hợp lệ
    }


# ---------------------------------------------------------------------------
# 4b. Kiểu JSON: producer gửi số/boolean dưới dạng chuỗi
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("version", [2, "2", " 2 "])
def test_schema_version_number_or_string_is_accepted(spark, version):
    routed = route(spark, [ride("e1", "r1", "2025-03-31T08:01:00-04:00", schema_version=version)])
    assert routed.rejected.count() == 0
    assert [r[DA.REQUEST_COUNT] for r in DA.count_requests(routed.requests).collect()] == [1]


def test_other_schema_versions_are_rejected(spark):
    versions = {"v-float": 2.0, "v-float-str": "2.0", "v-text": "v2", "v-one": 1, "v-one-str": "1",
                "v-empty": "", "v-bool": True, "v-null": None}
    routed = route(spark, [
        ride(eid, f"r-{eid}", "2025-03-31T08:01:00-04:00", schema_version=v) for eid, v in versions.items()
    ])
    assert routed.requests.count() == 0
    rows = {r.event_id: r for r in routed.rejected.collect()}
    assert {eid: r[P.REJECT_REASON] for eid, r in rows.items()} == {
        eid: "unsupported_schema_version" for eid in versions
    }
    assert dict(routed.rejected.dtypes)["schema_version"] == "int"
    assert rows["v-one-str"].schema_version == 1
    assert rows["v-float"].schema_version is None and rows["v-text"].schema_version is None


def test_numeric_strings_are_read_and_unreadable_values_are_invalid(spark):
    cases = {
        # request_id: (trường ghi đè, lý do không ghép mong đợi)
        "ok-str": ({"pickup_lat": "40.75", "pickup_lon": " -73.99 ", "dropoff_lat": "40.76",
                    "dropoff_lon": "-73.98", "source_duration_seconds": "600"}, None),
        "lat-text": ({"pickup_lat": "abc"}, "invalid_pickup_coordinates"),
        "lat-bool": ({"pickup_lat": True}, "invalid_pickup_coordinates"),
        "lon-text": ({"dropoff_lon": "abc"}, "invalid_dropoff_coordinates"),
        "lat-range": ({"pickup_lat": "91"}, "invalid_pickup_coordinates"),
        "lat-inf": ({"pickup_lat": "Infinity"}, "invalid_pickup_coordinates"),
        "lat-empty": ({"pickup_lat": ""}, "missing_pickup_coordinates"),
        "lat-nan": ({"pickup_lat": "NaN"}, "missing_pickup_coordinates"),
        "lat-blank": ({"dropoff_lat": "  "}, "missing_dropoff_coordinates"),
        "dur-text": ({"source_duration_seconds": "abc"}, "invalid_source_duration"),
        "dur-inf": ({"source_duration_seconds": "Infinity"}, "invalid_source_duration"),
        "dur-empty": ({"source_duration_seconds": ""}, "missing_source_duration"),
        "dur-nan": ({"source_duration_seconds": "NaN"}, "missing_source_duration"),
        "dur-neg": ({"source_duration_seconds": "-5"}, "negative_source_duration"),
    }
    routed = route(spark, [
        ride(f"e-{rid}", rid, "2025-03-31T08:01:00-04:00", **over) for rid, (over, _) in cases.items()
    ])
    rows = {r.request_id: r for r in routed.requests.collect()}
    assert routed.rejected.count() == 0 and set(rows) == set(cases)  # không request nào mất nhu cầu
    assert {rid: r[P.MATCH_INELIGIBLE_REASON] for rid, r in rows.items()} == {
        rid: why for rid, (_, why) in cases.items()
    }
    assert all(r[P.MATCH_ELIGIBLE] is (cases[rid][1] is None) for rid, r in rows.items())
    ok = rows["ok-str"]
    assert (ok.pickup_lat, ok.pickup_lon, ok.dropoff_lat, ok.dropoff_lon) == (40.75, -73.99, 40.76, -73.98)
    assert ok.source_duration_seconds == 600.0
    assert rows["lat-text"].pickup_lat is None and rows["lat-nan"].pickup_lat is None
    assert "invalid_source_duration" in P.MATCH_INELIGIBLE_REASONS


def test_coordinates_simulated_accepts_boolean_or_string_and_never_rejects(spark):
    values = {"b-true": True, "b-false": False, "s-true": "TRUE", "s-false": " False ",
              "yes": "yes", "one": 1, "none": None}
    routed = route(spark, [
        ride(f"e-{rid}", rid, "2025-03-31T08:01:00-04:00", coordinates_simulated=v) for rid, v in values.items()
    ])
    rows = {r.request_id: r for r in routed.requests.collect()}
    assert {rid: r.coordinates_simulated for rid, r in rows.items()} == {
        "b-true": True, "b-false": False, "s-true": True, "s-false": False,
        "yes": None, "one": None, "none": None,
    }
    assert all(r[P.MATCH_ELIGIBLE] for r in rows.values()) and routed.rejected.count() == 0


def test_branch_output_types_are_normalized(spark):
    at = "2025-03-31T08:01:00-04:00"
    routed = route(spark, [
        ride("e1", "r1", at, schema_version="2"),
        pickup("p1", "t1", ["r1"], at, pickup_lat="40.75"),
        dropoff("d1", "t1", "r1", at, dropoff_lon="-73.98"),
    ])
    requests = dict(routed.requests.dtypes)
    for name in ("pickup_lat", "pickup_lon", "dropoff_lat", "dropoff_lon", "source_duration_seconds"):
        assert requests[name] == "double", name
    assert requests["coordinates_simulated"] == "boolean"
    assert dict(routed.pickups.dtypes)["pickup_lat"] == "double"
    assert dict(routed.dropoffs.dtypes)["dropoff_lon"] == "double"
    assert routed.pickups.first().pickup_lat == 40.75
    assert routed.dropoffs.first().dropoff_lon == -73.98
    prepared = R.prepare_events(static_raw(spark, [ride("e1", "r1", at, schema_version="2")]), REPLAY)
    assert dict(prepared.dtypes)["schema_version"] == "int" and prepared.first().schema_version == 2


# ---------------------------------------------------------------------------
# 4c. scope_id bắt buộc
# ---------------------------------------------------------------------------
def test_scope_id_is_required_for_every_event_type(spark):
    at = "2025-03-31T08:01:00-04:00"
    routed = route(spark, [
        ride("e1", "r1", at, scope_id=None),
        ride("e2", "r2", at, scope_id="   "),
        pickup("p1", "t1", ["r1"], at, scope_id=""),
        dropoff("d1", "t1", "r1", at, scope_id=None),
        ride("", "r3", at, scope_id=None),  # missing_scope_id đứng trước missing_event_id
        ride("e4", "r4", at, replay_id="", scope_id=None),  # missing_replay_id đứng trước
        ride("e5", "r5", at, scope_id=f"  {SCOPE}  "),  # được trim
    ])
    assert [r.scope_id for r in routed.requests.collect()] == [SCOPE]
    assert routed.pickups.count() == 0 and routed.dropoffs.count() == 0
    assert sorted(reasons(routed)) == ["missing_replay_id"] + ["missing_scope_id"] * 5


# ---------------------------------------------------------------------------
# 5. Lý do loại cấp sự kiện
# ---------------------------------------------------------------------------
def test_envelope_reject_reasons(spark):
    old_payload = json.dumps(  # hợp đồng cũ: không có schema_version
        {"replay_id": REPLAY, "event_id": "old-1", "pickup_at": "2025-03-31T08:01:00-04:00", "pickup_zone_id": 161}
    )
    lines = [
        ride("s1", "r1", "2025-03-31T08:01:00-04:00", schema_version=1),
        old_payload,
        ride("s3", "r3", "2025-03-31T08:01:00-04:00", schema_version=3),
        ride("t1", "r4", "2025-03-31T08:01:00-04:00", event_type="ride_cancelled"),
        "{not json",
        ride("n1", "r5", "2025-03-31T08:01:00", event_at="2025-03-31T08:01:00"),  # không offset
        ride("n2", "r6", "2025-03-31T08:01:00-04:00", requested_at="2025-03-31T08:01:00"),  # chỉ requested_at thiếu offset
        ride("m1", "r7", "2025-03-31T08:01:00-04:00", event_at="2025-03-31T08:02:00-04:00"),  # event_at lệch
        ride("", "r8", "2025-03-31T08:01:00-04:00"),
        ride("x1", "r9", "2025-03-31T08:01:00-04:00", replay_id=""),
    ]
    routed = route(spark, lines)
    assert routed.requests.count() == 0
    def key(row):
        try:
            body = json.loads(row.raw_value)
        except ValueError:
            return "malformed"
        return body.get("request_id") or body["event_id"]

    got = {key(r): r[P.REJECT_REASON] for r in routed.rejected.collect()}
    assert got == {
        "r1": "unsupported_schema_version",
        "old-1": "unsupported_schema_version",
        "r3": "unsupported_schema_version",
        "r4": "unknown_event_type",
        "malformed": "malformed_event",
        "r5": "missing_timezone_offset",
        "r6": "missing_timezone_offset",
        "r7": "event_at_mismatch",
        "r8": "missing_event_id",
        "r9": "missing_replay_id",
    }
    cols = routed.rejected.columns
    assert cols == list(R.REJECTED_COLUMNS) and "kafka_offset" in cols


def test_event_at_mismatch_for_pickup_and_dropoff(spark):
    lines = [
        pickup("p1", "t1", ["r1"], "2025-03-31T08:03:00-04:00", event_at="2025-03-31T08:04:00-04:00"),
        dropoff("d1", "t1", "r1", "2025-03-31T08:10:00-04:00", event_at="2025-03-31T08:11:00-04:00"),
    ]
    routed = route(spark, lines)
    assert reasons(routed) == ["event_at_mismatch", "event_at_mismatch"]
    assert routed.pickups.count() == 0 and routed.dropoffs.count() == 0


# ---------------------------------------------------------------------------
# 6. Ràng buộc request_ids / trip_mode
# ---------------------------------------------------------------------------
def test_pickup_request_ids_vs_trip_mode(spark):
    at = "2025-03-31T08:03:00-04:00"
    lines = [
        pickup("ok1", "t1", ["r1"], at),  # solo, 1
        pickup("ok2", "t2", ["r2", "r3"], at),  # shared, 2
        pickup("bad1", "t3", ["r4"], at, mode="shared"),  # shared nhưng 1 request
        pickup("bad2", "t4", ["r5", "r6"], at, mode="solo"),  # solo nhưng 2 request
        pickup("bad3", "t5", ["r7", "r7"], at, mode="shared"),  # trùng request_id
        pickup("bad4", "t6", [], at, mode="solo"),
        pickup("bad5", "t7", ["r8", "r9", "r10"], at, mode="shared"),
        pickup("bad6", "t8", ["r11"], at, mode="pool"),
        pickup("bad7", "t9", ["r12"], at, pickup_zone_id=None),
    ]
    routed = route(spark, lines)
    assert sorted(r.trip_id for r in routed.pickups.collect()) == ["t1", "t2"]
    got = {r.event_id: r[P.REJECT_REASON] for r in routed.rejected.collect()}
    assert got == {
        "bad1": "trip_mode_request_ids_mismatch",
        "bad2": "trip_mode_request_ids_mismatch",
        "bad3": "invalid_request_ids",
        "bad4": "invalid_request_ids",
        "bad5": "invalid_request_ids",
        "bad6": "invalid_trip_mode",
        "bad7": "missing_pickup_zone_id",
    }


def test_dropoff_field_validation(spark):
    at = "2025-03-31T08:10:00-04:00"
    lines = [
        dropoff("d1", None, "r1", at),
        dropoff("d2", "t1", None, at),
        dropoff("d3", "t1", "r1", at, completed_at=None),
        dropoff("d4", "t1", "r1", at, dropoff_zone_id=None),
        dropoff("d5", "t1", "r1", at, dropoff_zone_id="x"),
    ]
    got = {r.event_id: r[P.REJECT_REASON] for r in route(spark, lines).rejected.collect()}
    assert got == {
        "d1": "missing_trip_id",
        "d2": "missing_request_id",
        "d3": "missing_completed_at",
        "d4": "missing_dropoff_zone_id",
        "d5": "invalid_dropoff_zone_id",
    }


# ---------------------------------------------------------------------------
# 7. Phiên khác
# ---------------------------------------------------------------------------
def test_other_replay_is_filtered_and_counted_separately(spark):
    other = ride("o1", "r1", "2025-03-31T08:01:00-04:00", replay_id="another-session")
    other_bad = ride("o2", "r2", "2025-03-31T08:01:00-04:00", replay_id="another-session", pickup_zone_id=None)
    mine = ride("e1", "r1", "2025-03-31T08:01:00-04:00")
    routed = route(spark, [other, other_bad, mine])
    assert [r.replay_id for r in routed.requests.collect()] == [REPLAY]
    assert routed.rejected.count() == 0  # phiên khác không phải lỗi

    prepared = R.prepare_events(static_raw(spark, [other, other_bad, mine]), REPLAY)
    row = prepared.agg(*R.stream_quality_columns()).first().asDict()
    assert row["rows_received"] == 3 and row["rows_other_replay"] == 2
    assert row["rows_valid"] == 1 and row["valid_ride_requested"] == 1
    assert row["rejected_missing_pickup_zone_id"] == 0  # lỗi của phiên khác không bị tính


def test_quality_counts_by_reason_and_event_type(spark):
    at = "2025-03-31T08:03:00-04:00"
    lines = [
        ride("e1", "r1", at),
        ride("e2", "r2", at, pickup_zone_id=None),
        pickup("p1", "t1", ["r1"], at, pickup_zone_id=None),
        pickup("p2", "t2", ["r1"], at, mode="shared"),
        dropoff("d1", "t1", "r1", at),
        ride("e3", "r3", at, schema_version=1),
        "{bad",
        ride("e4", "r4", at, pickup_lat=999),
        ride("o1", "r5", at, replay_id="another-session", pickup_lat=999),  # phiên khác, không ghép được
        ride("e5", "r6", at, scope_id=None),
    ]
    row = R.prepare_events(static_raw(spark, lines), REPLAY).agg(*R.stream_quality_columns()).first().asDict()
    assert row["rows_received"] == 10 and row["rows_valid"] == 3
    assert row["rows_other_replay"] == 1
    assert row["rows_match_ineligible"] == 1  # không tính o1 của phiên khác
    assert row["rejected_missing_scope_id"] == 1
    assert row["rejected_ride_requested_missing_scope_id"] == 1
    assert row["rejected_missing_pickup_zone_id"] == 2
    assert row["rejected_ride_requested_missing_pickup_zone_id"] == 1
    assert row["rejected_pickup_completed_missing_pickup_zone_id"] == 1
    assert row["rejected_pickup_completed_trip_mode_request_ids_mismatch"] == 1
    assert row["rejected_ride_requested_unsupported_schema_version"] == 1
    assert row["rejected_unknown_malformed_event"] == 1
    assert row["valid_ride_requested"] == 2 and row["valid_pickup_completed"] == 0
    assert row["valid_dropoff_completed"] == 1


# ---------------------------------------------------------------------------
# 8. Stream thật: JSONL + checkpoint
# ---------------------------------------------------------------------------
def _write_batch(directory, name, lines):
    directory.mkdir(parents=True, exist_ok=True)
    tmp = directory / f".{name}.tmp"
    tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.replace(tmp, directory / name)


def _run(spark, events_dir, checkpoint):
    updates = []
    raw = R.read_jsonl_events(spark, str(events_dir))
    counts = DA.build_replay_counts(raw, REPLAY)
    query = DA.start_replay_counts(counts, lambda rows, bid: updates.append(rows), str(checkpoint), available_now=True)
    summaries = R.wait_and_log(query, poll_seconds=1)
    return updates, summaries, query


def _latest(updates):
    state = {}
    for rows in updates:
        for r in rows:
            state[(r["zone_id"], r[P.WINDOW_START])] = r[DA.REQUEST_COUNT]
    return state


def test_stream_restart_with_same_checkpoint_does_not_recount(spark, tmp_path):
    events = tmp_path / "events"
    _write_batch(events, "b0.jsonl", [
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),
        ride("e2", "r2", "2025-03-31T08:05:00-04:00"),
        pickup("p1", "t1", ["r1"], "2025-03-31T08:06:00-04:00"),
    ])
    _write_batch(events, "b1.jsonl", [
        ride("e3", "r3", "2025-03-31T08:14:00-04:00"),
        ride("e2", "r2", "2025-03-31T08:05:00-04:00"),  # trùng event_id
        ride("e9", "r3", "2025-03-31T08:14:00-04:00"),  # trùng request_id
        ride("e4", "r4", "2025-03-31T08:20:00-04:00"),
        ride("o1", "r5", "2025-03-31T08:02:00-04:00", replay_id="another-session"),
        "{not json",
    ])
    updates, summaries, query = _run(spark, events, tmp_path / "ckpt")
    assert _latest(updates) == {
        (161, "2025-03-31T08:00:00-04:00"): 3,
        (161, "2025-03-31T08:15:00-04:00"): 1,
    }
    totals = R.total_quality(summaries)
    assert totals["duplicates_dropped"] == 2  # một ở tầng sự kiện, một ở tầng nghiệp vụ
    assert totals["rows_other_replay"] == 1
    assert totals["rejected_malformed_event"] == 1
    assert totals["valid_pickup_completed"] == 1

    # Khởi động lại cùng checkpoint: gửi lại sự kiện cũ, cộng một request mới.
    _write_batch(events, "b2.jsonl", [
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),
        ride("e5", "r2", "2025-03-31T08:05:00-04:00"),  # request_id cũ, event_id mới
        ride("e6", "r6", "2025-03-31T08:10:00-04:00"),
    ])
    updates2, summaries2, _ = _run(spark, events, tmp_path / "ckpt")
    assert _latest(updates2) == {(161, "2025-03-31T08:00:00-04:00"): 4}
    assert R.total_quality(summaries2)["duplicates_dropped"] == 2


def test_progress_operator_name_of_dedupe_within_watermark(spark, tmp_path):
    """Tên operator của dropDuplicatesWithinWatermark lấy từ progress thật, không đoán."""
    events = tmp_path / "events"
    _write_batch(events, "b0.jsonl", [
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),
    ])
    _, summaries, query = _run(spark, events, tmp_path / "ckpt")
    names = {op["operatorName"] for p in query.recentProgress for op in (p.get("stateOperators") or [])}
    dedupe_names = {n for n in names if "dedup" in n.lower()}
    assert dedupe_names, names
    assert all(R._is_dedupe_operator({"operatorName": n}) for n in dedupe_names), dedupe_names
    assert R.total_quality(summaries)["duplicates_dropped"] == 1


def test_progress_sums_all_dedupe_operators():
    ops = [
        {"operatorName": "dedupeWithinWatermark", "customMetrics": {"numDroppedDuplicateRows": 2}},
        {"operatorName": "dedupeWithinWatermark", "customMetrics": {"numDroppedDuplicateRows": 3}},
        {"operatorName": "stateStoreSave", "numRowsDroppedByWatermark": 1, "customMetrics": {}},
    ]
    s = R.summarize_progress({"batchId": 1, "numInputRows": 9, "stateOperators": ops})
    assert (s["duplicates_dropped"], s["late_rows_dropped"]) == (5, 1)


# ---------------------------------------------------------------------------
# 9. Parquet history → bảng nhu cầu lịch sử
# ---------------------------------------------------------------------------
def test_history_pickup_at_becomes_requested_at(spark):
    df = spark.createDataFrame(
        [
            ("h-1", "2025-01-13T13:01:00Z", 161, 230, "2025-01-13T13:20:00Z", None),
            ("h-2", "2025-01-13T13:05:00Z", 161, 230, "2025-01-13T13:25:00Z", "invalid_pickup_zone"),
            ("h-3", "2025-01-13T13:06:00Z", None, 230, None, None),
        ],
        "source_record_id string, p string, pickup_zone_id int, dropoff_zone_id int, d string, validation_error string",
    ).select(
        "source_record_id",
        F.to_timestamp("p").alias("pickup_at"),
        "pickup_zone_id",
        "dropoff_zone_id",
        F.to_timestamp("d").alias("dropoff_at"),
        "validation_error",
    )
    out = P.prepare_history_requests(df)
    assert "pickup_at" not in out.columns
    for col in ("requested_at", "source_record_id", "pickup_zone_id", "dropoff_zone_id", "dropoff_at"):
        assert col in out.columns
    rows = {r.source_record_id: r for r in out.collect()}
    assert rows["h-1"][P.REJECT_REASON] is None
    assert P.format_iso(F.lit(rows["h-1"].requested_at)) is not None
    assert rows["h-2"][P.REJECT_REASON] == "source_validation_error"  # tôn trọng validation_error
    assert rows["h-3"][P.REJECT_REASON] == "missing_pickup_zone_id"
    valid = P.valid_requests(out).collect()
    assert [r.source_record_id for r in valid] == ["h-1"]
    assert valid[0].dropoff_zone_id == 230
    # 13:01Z = 08:01 EST; timestamp được giữ nguyên thời điểm.
    got = out.filter(F.col("source_record_id") == "h-1").select(
        F.date_format("requested_at", "yyyy-MM-dd HH:mm").alias("t")
    ).first().t
    assert got == "2025-01-13 08:01"


def test_history_dst_local_strings_current_behaviour(spark):
    """Chuỗi giờ địa phương không offset ở thời điểm đổi giờ.

    TODO (DST, chờ Chính và Mạnh chốt chính sách): test này chỉ ghi lại hành vi hiện tại của
    Spark khi hiểu chuỗi không offset theo giờ New York, KHÔNG phải chính sách đã chốt.

    * 2025-03-09 02:30 không tồn tại (02:00 nhảy thành 03:00).
    * 2025-11-02 01:30 mơ hồ (xảy ra hai lần: EDT rồi EST).
    """
    df = spark.createDataFrame(
        [("a", "2025-03-09T02:30:00", 161), ("b", "2025-11-02T01:30:00", 161)],
        "id string, tpep_pickup_datetime string, pulocationid int",
    )
    out = {
        r.id: r.t
        for r in P.prepare_history_requests(df)
        .select("id", F.date_format(F.col("requested_at").cast("timestamp"), "yyyy-MM-dd'T'HH:mm:ssXXX").alias("t"))
        .collect()
    }
    # Giờ không tồn tại bị đẩy sang 03:30 EDT; giờ mơ hồ lấy lần đầu (EDT, -04:00).
    assert out["a"] == "2025-03-09T03:30:00-04:00"
    assert out["b"] == "2025-11-02T01:30:00-04:00"
