# Dữ liệu mẫu dùng chung cho các khối chạy thử (__main__) và tests/e2e_pipeline.py.
#
# Archive nhỏ đúng định dạng của ingestion (event_archive, nhánh demo/ingestion): tệp JSON Lines raw và
# admission, receipt nằm trong snapshot. Không dùng cho dữ liệu thật.
#
# Đầu vào
# - Một thư mục tạm.
#
# Đầu ra
# - Tệp snapshot đọc được bằng batch/archive_input.py; dòng history Parquet và manifest v2.
"""Dữ liệu mẫu: sự kiện, archive/snapshot, history và bản công bố nhỏ.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.demo_snapshot``

Giờ trong dữ liệu mẫu là giờ New York ngày thứ Hai 31/03/2025 (EDT, ``-04:00``).
"""
from __future__ import annotations

import base64
import json
from hashlib import sha256
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

SCOPE = "replay-demo"
REPLAY = "demo-01"
POLICY = "watermark-1"
TOPIC = "taxi-events"
DAY = "2025-03-31"
D = date(2025, 3, 31)
SNAPSHOT_ID = "snapshot-demo"
_KAFKA_MS = 1_743_422_400_000  # timestamp Kafka của offset 0; offset n cộng thêm n mili giây


def local(clock: str, day: str = DAY, offset: str = "-04:00") -> str:
    """``"08:01"`` → ``"2025-03-31T08:01:00-04:00"``; nhận cả ``"08:01:30"``."""
    return f"{day}T{clock}{':00' if len(clock) == 5 else ''}{offset}"


def at(clock: str, day: str = DAY) -> datetime:
    return datetime.fromisoformat(local(clock, day))


def utc(clock: str, day: str = DAY) -> datetime:
    return at(clock, day).astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Sự kiện schema_version = 2
# ---------------------------------------------------------------------------
def _event(kind: str, time_field: str, event_id: str, when: str, **fields: Any) -> Dict[str, Any]:
    return {
        "schema_version": 2, "event_id": event_id, "replay_id": REPLAY, "scope_id": SCOPE,
        "event_type": kind, "event_at": when, time_field: when, "source_kind": "dispatch", **fields,
    }


def ride(request_id: str, when: str, zone: int = 161, event_id: Optional[str] = None, **over: Any) -> Dict[str, Any]:
    event = _event(
        "ride_requested", "requested_at", event_id or f"req-{request_id}", when,
        request_id=request_id, pickup_zone_id=zone, dropoff_zone_id=230, pickup_lat=40.75, pickup_lon=-73.98,
        dropoff_lat=40.76, dropoff_lon=-73.97, source_duration_seconds=600, coordinates_simulated=True,
    )
    event["source_kind"] = "nyc_replay"
    event.update(over)
    return event


def pickup(trip_id: str, request_ids: Sequence[str], when: str, zone: int = 161,
           event_id: Optional[str] = None) -> Dict[str, Any]:
    return _event(
        "pickup_completed", "picked_up_at", event_id or f"pick-{trip_id}", when,
        trip_id=trip_id, request_ids=list(request_ids), pickup_zone_id=zone, pickup_lat=40.75,
        pickup_lon=-73.98, trip_mode="solo" if len(request_ids) == 1 else "shared", outbox_id=f"out-{trip_id}",
    )


def dropoff(trip_id: str, request_id: str, when: str, zone: int = 230,
            event_id: Optional[str] = None) -> Dict[str, Any]:
    return _event(
        "dropoff_completed", "completed_at", event_id or f"drop-{trip_id}-{request_id}", when,
        trip_id=trip_id, request_id=request_id, dropoff_zone_id=zone, dropoff_lat=40.76, dropoff_lon=-73.97,
        scheduled_event_id=f"scheduled-{trip_id}-{request_id}",
    )


def sample_events() -> List[Dict[str, Any]]:
    """Vùng 161: request theo khung 08:00/15/30/45 là 3, 0, 1, 2; ba pickup, hai dropoff."""
    return [
        ride("a", local("08:01")), ride("b", local("08:02")), ride("c", local("08:03")),
        ride("d", local("08:31")), ride("e", local("08:46")), ride("f", local("08:47")),
        pickup("x1", ["a", "b"], local("08:10")), pickup("x2", ["c"], local("08:12")),
        pickup("x3", ["d"], local("08:35")),
        dropoff("x1", "a", local("08:25")), dropoff("x1", "b", local("08:40")),
    ]


# ---------------------------------------------------------------------------
# Archive và snapshot
# ---------------------------------------------------------------------------
def raw_record(offset: int, event: Dict[str, Any], topic: str = TOPIC, partition: int = 0) -> Dict[str, Any]:
    """Một dòng raw như ``_raw_record`` của ingestion."""
    value = json.dumps(event, ensure_ascii=False).encode("utf-8")
    identity = {
        k: event[k] for k in ("event_id", "event_type", "replay_id", "scope_id", "event_at")
        if isinstance(event.get(k), str) and event[k]
    }
    return {
        "topic": topic, "partition": partition, "offset": offset, "kafka_timestamp_ms": _KAFKA_MS + offset,
        "key_base64": base64.b64encode(b"key").decode("ascii"),
        "value_base64": base64.b64encode(value).decode("ascii"), "headers": [], **identity,
    }


class SampleArchive:
    """Archive trong một thư mục: :meth:`events`, :meth:`accept_all`, rồi :meth:`snapshot`."""

    def __init__(self, root: Any) -> None:
        self.root = Path(root)
        self.receipts: List[Dict[str, Any]] = []
        self.records: List[Dict[str, Any]] = []

    def _segment(self, kind: str, rows: List[Dict[str, Any]], **metadata: Any) -> None:
        archive_id = f"{kind}-{len(self.receipts)}"
        path = self.root / "archive" / kind / f"{archive_id}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in rows), encoding="utf-8")
        self.receipts.append({
            "archive_id": archive_id, "kind": kind, "status": "committed", "hdfs_path": str(path),
            "sha256": sha256(path.read_bytes()).hexdigest(), "row_count": len(rows),
            **metadata, "receipt_uri": f"{path}.receipt.json",
        })

    def events(self, events: Sequence[Dict[str, Any]], start: int = 0) -> None:
        rows = [raw_record(start + i, e) for i, e in enumerate(events)]
        self.records.extend(rows)
        self._segment("events", rows, topic=TOPIC, partition=0, offset_start=start, offset_end=start + len(rows),
                      scopes=[[SCOPE, REPLAY]])

    def accept_all(self) -> None:
        """Ledger chấp nhận mọi offset đã ghi."""
        rows = [
            {
                "kind": "admission", "entry_id": f"admission-0-{r['offset']}", "scope_id": SCOPE,
                "replay_id": REPLAY, "policy_version": POLICY, "topic": TOPIC, "partition": 0,
                "offset": r["offset"], "event_id": r.get("event_id"), "event_at": r.get("event_at"),
                "ingested_at": local("08:00"), "decision": "accepted", "reason": "on_time", "watermark_at": None,
            }
            for r in self.records
        ]
        self._segment("admission", rows, scope_id=SCOPE, replay_id=REPLAY)

    def ranges(self) -> List[Dict[str, Any]]:
        spans: Dict[Any, List[int]] = defaultdict(list)
        for r in self.records:
            spans[r["topic"], r["partition"]].append(r["offset"])
        return [
            {"topic": topic, "partition": partition, "offset_start": min(o), "offset_end": max(o) + 1}
            for (topic, partition), o in sorted(spans.items())
        ]

    def snapshot(self, directory: Any = None, range_start: str = "08:00", range_end: str = "09:00",
                 cutoff: str = "09:00", snapshot_id: str = SNAPSHOT_ID, ranges: Optional[List[Dict]] = None) -> str:
        """Ghi tệp snapshot với độ phủ đã xác nhận ``[range_start, range_end)``; trả đường dẫn."""
        data = {
            "version": 1, "scope_id": SCOPE, "replay_id": REPLAY, "cutoff": local(cutoff),
            "admission_policy_version": POLICY,
            "coverage": {"status": "confirmed", "range_start": local(range_start), "range_end": local(range_end)},
            "archive_offset_ranges": self.ranges() if ranges is None else ranges,
            "receipts": self.receipts, "input_snapshot_id": snapshot_id,
        }
        folder = Path(directory) if directory else self.root / "archive" / "snapshots"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{snapshot_id}.json"
        path.write_text(json.dumps(data, sort_keys=True) + "\n", encoding="utf-8")
        return str(path)


def sample_archive(root: Any) -> SampleArchive:
    archive = SampleArchive(root)
    archive.events(sample_events())
    archive.accept_all()
    return archive


# ---------------------------------------------------------------------------
# History (đầu vào Batch 1) và manifest v2
# ---------------------------------------------------------------------------
def write_history(spark: Any, root: Any) -> str:
    """History của thứ Hai 24/03: vùng 161 có 3 request ở khung 08:00. Trả đường dẫn manifest."""
    from pyspark.sql import functions as F

    ddl = ("source_record_id string, source_file string, p string, d string, pickup_zone_id int, "
           "dropoff_zone_id int, validation_error string")
    rows = [(f"h#{i}", "raw.parquet", f"2025-03-24T12:0{i}:00Z", None, 161, 161, None) for i in (1, 2, 3)]
    data = Path(root) / "history"
    (
        spark.createDataFrame(rows, ddl)
        .withColumn("pickup_at", F.to_timestamp("p"))
        .withColumn("dropoff_at", F.to_timestamp("d"))
        .drop("p", "d")
        .coalesce(1)
        .write.mode("overwrite")
        .parquet(str(data))
    )
    entry = {
        "dataset_role": "history", "status": "ready", "source_id": "tlc-yellow-taxi", "source_version": "2025-01",
        "range_start": local("00:00", "2025-03-24"), "range_end": local("00:00"),
        "raw_path": str(data), "parquet_path": str(data), "row_count": len(rows),
        "coverage": {
            "status": "confirmed", "range_start": local("08:00", "2025-03-24"),
            "range_end": local("09:00", "2025-03-24"), "zone_scope": "all_zones_in_source", "invalid_pickup_rows": 0,
        },
    }
    manifest = Path(root) / "history-manifest.json"
    manifest.write_text(json.dumps({"version": 2, "publication_id": "pub-demo", "datasets": [entry]}),
                        encoding="utf-8")
    return str(manifest)


# ---------------------------------------------------------------------------
# Bản công bố nhỏ của batch (dựng thẳng, không tính bằng Spark)
# ---------------------------------------------------------------------------
def publish_sample(repository: Any, version: str = "v1", zone: int = 161, all_days: float = 1.0,
                   same_weekday: float = 4.0, counts: Sequence[int] = (2, 5), scope: str = SCOPE) -> None:
    """Công bố vào kho staging: baseline khung 08:00, chuỗi gradient kết thúc 08:00 và trung bình pickup."""
    end = utc("08:00")
    starts = [end - timedelta(minutes=15 * (len(counts) - i)) for i in range(len(counts))]
    repository.begin_batch_run(scope, version, {
        "input_snapshot_id": version, "cutoff": at("09:00"), "snapshot_cutoff": at("09:00"),
        "archive_offset_ranges": [{"topic": TOPIC, "partition": 0, "offset_start": 0, "offset_end": 5}],
        "admission_policy_version": POLICY, "coverage": {"status": "pending", "reason": "demo"},
    })
    repository.stage_baselines(scope, version, [
        {
            "scope_id": scope, "batch_version": version, "baseline_type": kind, "zone_id": zone, "slot_15m": 32,
            "weekday_key": key, "applies_on": D, "request_sum": int(value * 4), "reference_windows": 4,
            "baseline_value": float(value), "history_start": None, "history_end": None, "cutoff": utc("09:00"),
        }
        for kind, key, value in (("all_days", 0, all_days), ("same_weekday", 1, same_weekday))
    ])
    gradients = [
        {
            "scope_id": scope, "batch_version": version, "zone_id": zone, "business_date": D, "series_end": end,
            "pair_index": i, "previous_window_start": starts[i - 1], "previous_count": counts[i - 1],
            "current_window_start": starts[i], "current_count": counts[i],
            "gradient": (counts[i] - counts[i - 1]) / 15, "K": len(counts), "cutoff": end,
        }
        for i in range(1, len(counts))
    ]
    series = [{"scope_id": scope, "batch_version": version, "zone_id": zone, "business_date": D, "series_end": end,
               "K": len(counts), "status": "ok", "reason": None, "cutoff": end}]
    repository.stage_gradients(scope, version, gradients, series)
    repository.stage_daily_pickups(scope, version, [{
        "scope_id": scope, "batch_version": version, "zone_id": zone, "business_date": D, "cutoff": utc("09:00"),
        "pickup_trip_sum": 3, "active_window_count": 2, "average_pickup_trips": 1.5, "is_day_final": False,
        "covered_window_count": 36, "expected_window_count": 36, "coverage_status": "complete",
    }])
    repository.publish_batch_run(scope, version, {"B1": "succeeded", "B2": "succeeded", "B3": "succeeded"}, [])


def _demo() -> None:
    import tempfile

    with tempfile.TemporaryDirectory() as root:
        archive = sample_archive(root)
        path = archive.snapshot()
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        print(f"sự kiện: {len(archive.records)}, receipt: {[r['kind'] for r in data['receipts']]}")
        print(f"khoảng offset: {data['archive_offset_ranges']}")
        assert len(archive.records) == 11 and data["archive_offset_ranges"][0]["offset_end"] == 11
        assert [r["kind"] for r in data["receipts"]] == ["events", "admission"]
        print("OK")


if __name__ == "__main__":
    _demo()
