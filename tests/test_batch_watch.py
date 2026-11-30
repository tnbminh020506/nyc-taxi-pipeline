# 2.2 | Mạnh | Kiểm tra run_batch.py watch.
#
# Ca đầu chạy thật hai snapshot của cùng một archive nhỏ (cutoff 09:00 và 09:15 ngày 31/03/2025). Ca lỗi
# thay run_batch_cycle bằng hàm công bố thẳng vào kho staging, chỉ kiểm quy tắc của vòng quét.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_batch_watch.py
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

import archive_fixtures as AF  # noqa: E402
import published_fixtures as PF  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import orchestrator as O  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import published as PB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import staging as S  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import watch as W  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import request_repository as RR  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-batch-watch",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def write_snapshots(root, specs):
    """``specs``: (input_snapshot_id, cutoff, coverage_end). Cùng một archive, khác mốc."""
    archive = AF.Archive(root / "data")
    archive.events([
        AF.ride("A", AF.local("08:01")), AF.ride("B", AF.local("08:16")), AF.ride("C", AF.local("09:05")),
        AF.pickup("t", ["A"], AF.local("08:10")),
    ])
    archive.accept_all()
    folder = root / "snapshots"
    folder.mkdir()
    for snapshot_id, cutoff, end in specs:
        spec = archive.spec(coverage=("08:00", end), cutoff=cutoff, input_snapshot_id=snapshot_id)
        (folder / f"{snapshot_id}.json").write_text(json.dumps(spec), encoding="utf-8")
    return folder


def load_script(monkeypatch):
    spec = importlib.util.spec_from_file_location("run_batch_watch", ROOT / "scripts" / "run_batch.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    monkeypatch.setattr(SparkSession, "stop", lambda self: None)
    return script


def test_watch_once_publishes_each_snapshot_once(spark, tmp_path, monkeypatch):
    script = load_script(monkeypatch)
    # Tên tệp ngược thứ tự cutoff: "z-first" có cutoff sớm hơn.
    folder = write_snapshots(tmp_path, [("z-first", "09:00", "09:00"), ("a-second", "09:15", "09:15")])
    out, report = tmp_path / "out", tmp_path / "report.json"
    argv = [
        "watch", "--snapshot-dir", str(folder), "--range-start", AF.local("08:00"), "--output", str(out),
        "--zones", "161", "--once", "--report", str(report), "--conf", "spark.sql.shuffle.partitions=2",
    ]
    assert script.main(argv) == 0
    summary = json.loads(report.read_text(encoding="utf-8"))
    assert summary == {
        "processed": ["run-z-first", "run-a-second"], "skipped": [], "failed": {}, "latest": "run-a-second",
    }
    latest = json.loads((out / "latest").read_text(encoding="utf-8"))
    assert (latest["batch_version"], latest["seq"], latest["cutoff"]) == ("run-a-second", 2, AF.local("09:15"))
    for version, windows in (("run-z-first", 4), ("run-a-second", 5)):
        tables = {p.name for p in (out / version).iterdir() if p.is_dir()}
        assert tables == {
            "batch_runs", "batch_window_counts", "historical_baseline", "demand_gradients", "series_status",
            "daily_pickup_averages",
        }
        [part] = (out / version / "batch_window_counts").glob("part-*.csv")
        assert len(part.read_text(encoding="utf-8").splitlines()) == windows + 1  # 1 vùng × số khung, có header

    # Stream nạp đúng thứ tự công bố; trend lấy bản mới nhất có series_end <= as_of.
    repository = RR.InMemoryStreamRepository()
    loader = PB.BatchOutputLoader(spark, str(out), repository)
    assert loader.refresh() == 2 and loader.refresh() == 0
    assert [r["batch_version"] for r in repository.published_batch_runs(AF.SCOPE)] == ["run-z-first", "run-a-second"]
    assert repository.read_latest_trend(AF.SCOPE, 161, PF.at("09:15"))["batch_version"] == "run-a-second"
    assert repository.read_latest_trend(AF.SCOPE, 161, PF.at("09:00"))["batch_version"] == "run-z-first"

    # Chạy lại bằng tiến trình mới (kho giả rỗng): dựa vào thư mục đầu ra, không tính lại.
    def must_not_run(*args, **kwargs):
        raise AssertionError("không được tính lại")

    monkeypatch.setattr(O, "run_batch_cycle", must_not_run)
    marker_before = (out / "run-z-first" / "_published.json").read_text(encoding="utf-8")
    assert script.main(argv) == 0
    summary = json.loads(report.read_text(encoding="utf-8"))
    assert (summary["processed"], summary["skipped"]) == ([], ["run-z-first", "run-a-second"])
    assert (out / "run-z-first" / "_published.json").read_text(encoding="utf-8") == marker_before


def test_failures_do_not_block_newer_snapshots_and_are_retried(spark, tmp_path, monkeypatch):
    folder = write_snapshots(tmp_path, [("one", "08:30", "08:30"), ("two", "09:00", "09:00")])
    (folder / "broken.json").write_text("{", encoding="utf-8")
    (folder / "note.txt").write_text("không phải snapshot", encoding="utf-8")
    failing = ["one"]

    def fake_cycle(spark, snapshot, config, repository, history=None):
        if snapshot.input_snapshot_id in failing:
            raise RuntimeError("hỏng tạm thời")
        PF.publish(repository, config.batch_version, scope=snapshot.scope_id)

    monkeypatch.setattr(O, "run_batch_cycle", fake_cycle)
    out = str(tmp_path / "out")
    repository = S.InMemoryStagingRepository()
    config = O.BatchRunConfig(range_start=PF.at("08:00"))

    def once():
        return W.watch_once(spark, str(folder), out, config, repository)

    first = once()
    assert (first.processed, first.latest) == (["run-two"], "run-two")
    assert sorted(Path(uri).name for uri in first.failed) == ["broken.json", "one.json"]
    assert not (tmp_path / "out" / "run-one").exists()
    second = once()  # vẫn hỏng: thử lại, không đụng bản đã công bố
    assert (second.processed, second.skipped, len(second.failed)) == ([], ["run-two"], 2)

    failing.clear()
    # Sập giữa tệp dấu và con trỏ: vòng sau sửa con trỏ.
    third = once()
    assert third.processed == ["run-one"]
    # Bản cũ công bố muộn là bản công bố mới nhất (G27: theo thứ tự công bố).
    assert third.latest == "run-one"
    pointer = tmp_path / "out" / "latest"
    pointer.unlink()
    assert once().latest == "run-one" and json.loads(pointer.read_text(encoding="utf-8"))["seq"] == 2

    with pytest.raises(ValueError, match="batch_version"):
        W.watch_once(spark, str(folder), out, O.BatchRunConfig(range_start=PF.at("08:00"), batch_version="x"),
                     repository)
    with pytest.raises(FileNotFoundError):
        W.watch_once(spark, str(tmp_path / "missing"), out, config, repository)
