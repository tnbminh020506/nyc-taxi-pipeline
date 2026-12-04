# Bước 4.1 | Mạnh | Test end-to-end phần pipeline, chạy các script thật trên một máy.
#
# Đầu vào
# - Python 3.13, JDK 17 (image nyc-taxi-spark:py313). Không cần Kafka, HDFS, PostgreSQL.
#
# Đầu ra
# - PASS/FAIL từng kịch bản, output/pipeline-e2e/report.json; mã thoát khác 0 nếu có kịch bản hỏng.
#
# Cách chạy (tại thư mục gốc repo)
#   python tests/e2e_pipeline.py
"""Bốn kịch bản: admission → snapshot → batch; stream + API; chạy lại stream; API chỉ đọc.

Script được gọi qua subprocess: ``run_batch.py`` (baseline, watch), ``run_stream.py``, ``run_api.py``.
Gọi hàm trực tiếp ở hai chỗ không có điểm vào chạy được khi thiếu Kafka/kho thật: ledger admission
(``--queries admission`` cần Kafka) và archive/outbox (bản chép của ingestion trong ``ingestion_contract``).
"""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

REPORT = ROOT / "output" / "pipeline-e2e" / "report.json"
ZONES = "161,230"
SPIKE_K, SPIKE_M = "2", "2"
STREAM_TIMEOUT = 300


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def check_environment():
    if sys.version_info[:2] != (3, 13):
        raise SystemExit(
            f"Cần Python 3.13, đang là {sys.version.split()[0]}. Chạy trong image: "
            "docker build -t nyc-taxi-spark:py313 docker/spark"
        )
    java = shutil.which("java")
    version = subprocess.run([java, "-version"], capture_output=True, text=True).stderr if java else ""
    if not re.search(r'version "17\.', version):
        raise SystemExit("Cần JDK 17 trên PATH (JAVA_HOME). Dùng image nyc-taxi-spark:py313.")
    import pyspark

    return {"python": sys.version.split()[0], "java": version.splitlines()[0], "pyspark": pyspark.__version__}


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def script(name, *args):
    return [sys.executable, str(ROOT / "scripts" / name), *[str(a) for a in args]]


def run_script(work, label, name, *args, timeout=600):
    """Chạy script tới khi xong; trả stdout. Lỗi thì nêu đuôi log."""
    done = subprocess.run(script(name, *args), cwd=work, capture_output=True, text=True, timeout=timeout)
    (work / f"{label}.log").write_text(done.stdout + "\n--- stderr ---\n" + done.stderr, encoding="utf-8")
    check(done.returncode == 0, f"{label} thoát mã {done.returncode}:\n{done.stderr[-3000:]}")
    return done.stdout


class Service:
    """Một script chạy nền, ghi stdout/stderr ra tệp."""

    def __init__(self, work, label, name, *args):
        self.out, self.err = work / f"{label}.out", work / f"{label}.err"
        self._handles = [self.out.open("w"), self.err.open("w")]
        self.process = subprocess.Popen(script(name, *args), cwd=work, stdout=self._handles[0],
                                        stderr=self._handles[1])

    def wait_for(self, probe, what, timeout=STREAM_TIMEOUT):
        """Gọi ``probe`` tới khi trả giá trị đúng; lỗi kết nối hay chưa có dữ liệu thì thử lại."""
        deadline, last = time.monotonic() + timeout, None
        while time.monotonic() < deadline:
            check(self.process.poll() is None, f"tiến trình dừng sớm khi chờ {what}:\n{self.tail()}")
            try:
                value = probe()
                if value:
                    return value
            except Exception as error:  # chưa sẵn sàng
                last = error
            time.sleep(2)
        raise AssertionError(f"quá {timeout}s chờ {what} (lỗi cuối: {last}):\n{self.tail()}")

    def tail(self):
        return self.err.read_text(errors="replace")[-3000:]

    def stop(self):
        """Ctrl+C để script đóng API và in tổng kết; trả stdout."""
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(timeout=90)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        for handle in self._handles:
            handle.close()
        return self.out.read_text(encoding="utf-8", errors="replace")


# ---------------------------------------------------------------------------
# Kịch bản 1: admission → snapshot → batch
# ---------------------------------------------------------------------------
def batch_events(D):
    """Mẫu 08:00–09:00 thêm request g (khung 08:00 có 4), một bản gửi lại, một bản hỏng, một sự kiện 10:05."""
    events = D.sample_events() + [D.ride("g", D.local("08:05"))]
    events.sort(key=lambda e: e["event_at"])
    events += [
        D.ride("a", D.local("08:01")),  # gửi lại
        D.ride("bad", D.local("08:20"), pickup_zone_id=None),
        D.ride("late-marker", D.local("10:05")),  # đẩy watermark ledger tới 09:05
    ]
    return events


def admission_and_snapshot(spark, work):
    import ingestion_contract as IC
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.stream import admission as AD
    from pyspark.sql import functions as F

    events = batch_events(D)
    values = [json.dumps(e).encode("utf-8") for e in events]
    raw = spark.createDataFrame(
        [(v.decode("utf-8"), D.TOPIC, 0, i, 1_743_422_400 + i) for i, v in enumerate(values)],
        "value string, topic string, partition int, offset long, ts long",
    ).withColumn("timestamp", F.timestamp_seconds("ts")).drop("ts")
    rows = AD.to_admission_rows(AD.build_admission_events(raw, D.REPLAY))
    ledger = AD.InMemoryAdmissionRepository()
    AD.process_admission_batch(rows, 0, ledger, AD.AdmissionConfig(D.POLICY, D.SCOPE))
    entries = ledger.list_admissions(D.REPLAY)
    counts = {}
    for entry in entries:
        counts[entry["decision"]] = counts.get(entry["decision"], 0) + 1
    check(counts == {"accepted": len(events) - 2, "duplicate": 1, "quarantined": 1}, f"ledger: {counts}")
    coverage = AD.coverage_statement(ledger, D.REPLAY, D.at("08:00"))
    check(coverage["status"] == "confirmed"
          and datetime.fromisoformat(coverage["range_end"]) == D.at("09:00"), f"coverage: {coverage}")

    store = IC.LocalStore(work / "archive-store")
    records = [
        SimpleNamespace(topic=D.TOPIC, partition=0, offset=i, timestamp=1_743_422_400_000 + i, key=b"k",
                        value=v, headers=[])
        for i, v in enumerate(values)
    ]
    receipts = [IC.event_segment(store, records)] + IC.archive_journal(ledger, store, store.root)
    published = IC.publish_snapshot(store, store.root, {
        "scope_id": D.SCOPE, "replay_id": D.REPLAY, "admission_policy_version": D.POLICY,
        "cutoff": D.local("10:10"), "coverage": coverage,
        "archive_offset_ranges": [{"topic": D.TOPIC, "partition": 0, "offset_start": 0, "offset_end": len(events)}],
        "receipt_uris": [r["receipt_uri"] for r in receipts],
    })
    folder = work / "snapshots"
    folder.mkdir()
    shutil.copyfile(published["snapshot_uri"], folder / f"{published['input_snapshot_id']}.json")
    return folder, published["input_snapshot_id"], counts, coverage


def scenario_batch(context):
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.batch import published as PB
    from nyc_taxi_pipeline.pipeline.batch.window_summary import WINDOW_COUNT_SCHEMA
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    work = context["work"]
    spark = build_spark("e2e-prepare", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        snapshots, snapshot_id, ledger, coverage = admission_and_snapshot(spark, work)
        manifest = D.write_history(spark, work)
    finally:
        spark.stop()
    conf = ["--master", "local[2]", "--conf", "spark.sql.shuffle.partitions=2"]

    run_script(work, "baseline", "run_batch.py", "baseline", "--manifest", manifest, "--scope-id", D.SCOPE,
               "--batch-version", "history-v1", "--cutoff", D.local("09:00"), "--zones", ZONES,
               "--output", work / "baseline", "--report", work / "baseline.json", *conf)
    baseline = json.loads((work / "baseline.json").read_text(encoding="utf-8"))
    check(baseline["status"] == "succeeded" and baseline["output_rows"] == 2 * 96 * 2, f"baseline: {baseline}")

    output = work / "published"
    watch = ["watch", "--snapshot-dir", snapshots, "--range-start", D.local("08:00"), "--output", output,
             "--zones", ZONES, "--history-manifest", manifest, "--once", *conf]
    run_script(work, "watch1", "run_batch.py", *watch, "--report", work / "watch1.json")
    run_script(work, "watch2", "run_batch.py", *watch, "--report", work / "watch2.json")
    first = json.loads((work / "watch1.json").read_text(encoding="utf-8"))
    second = json.loads((work / "watch2.json").read_text(encoding="utf-8"))
    version = f"run-{snapshot_id}"
    check(first["processed"] == [version] and not first["failed"], f"watch lần 1: {first}")
    check(second["processed"] == [] and second["skipped"] == [version], f"watch lần 2: {second}")

    spark = build_spark("e2e-check", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        files = PB.Files(spark)
        run = PB.read_published(spark, files, str(output / version), 1)
        windows = PB.read_rows(spark, files, str(output / version / "batch_window_counts"), WINDOW_COUNT_SCHEMA)
    finally:
        spark.stop()

    # Tính tay theo sự kiện: (request, pickup_trip, dropoff_request, completed_trip, shared_trip).
    expected = {
        (161, "08:00"): (4, 2, 0, 0, 1), (161, "08:15"): (0, 0, 0, 0, 0), (161, "08:30"): (1, 1, 0, 0, 0),
        (161, "08:45"): (2, 0, 0, 0, 0), (230, "08:00"): (0, 0, 0, 0, 0), (230, "08:15"): (0, 0, 1, 0, 0),
        (230, "08:30"): (0, 0, 1, 1, 0), (230, "08:45"): (0, 0, 0, 0, 0),
    }
    names = ("request_count", "pickup_trip_count", "dropoff_request_count", "completed_trip_count",
             "shared_trip_count")
    got = {}
    for row in windows:
        local = row["window_start"].astimezone(timezone(timedelta(hours=-4))).strftime("%H:%M")
        if "08:00" <= local < "09:00":
            got[row["zone_id"], local] = tuple(row[n] for n in names)
            check(all(row[n] is not None for n in names), f"NULL trong khoảng đã xác nhận: {row}")
    check(got == expected, f"số đếm 15 phút: {got}")
    gradients = [g["gradient"] for g in sorted(run.gradients, key=lambda g: g["pair_index"]) if g["zone_id"] == 161]
    check([round(g * 15, 6) for g in gradients] == [-4, 1, 1], f"gradient: {gradients}")
    daily = {r["zone_id"]: r for r in run.daily if str(r["business_date"]) == D.DAY}
    check((daily[161]["pickup_trip_sum"], daily[161]["average_pickup_trips"]) == (3, 1.5), f"daily: {daily[161]}")
    slot32 = {r["baseline_type"]: r["baseline_value"] for r in run.baselines
              if r["zone_id"] == 161 and r["slot_15m"] == 32}
    check(slot32 == {"all_days": 3.0, "same_weekday": 3.0}, f"baseline slot 32: {slot32}")

    context.update(published=output, version=version)
    return {"ledger": ledger, "coverage_end": coverage["range_end"], "batch_version": version,
            "history_baseline_rows": baseline["output_rows"], "window_cells_checked": len(got),
            "gradients_161": gradients, "average_pickup_trips_161": daily[161]["average_pickup_trips"]}


# ---------------------------------------------------------------------------
# Kịch bản 2 và 3: stream
# ---------------------------------------------------------------------------
def write_stream_input(directory):
    """Mỗi tệp là một micro-batch, theo thứ tự thời gian. Chỉ A và B có tọa độ nên chỉ chúng ghép được."""
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D

    def ride(request_id, clock, **over):
        over.setdefault("pickup_lat", None)
        over.setdefault("pickup_lon", None)
        return D.ride(request_id, D.local(clock), **over)

    batches = [
        [ride("r0", "08:00:30"), ride("r1", "08:01"), ride("r2", "08:02"), ride("r3", "08:03"),
         ride("r1", "08:01"),  # gửi lại
         D.pickup("x1", ["r0", "r1"], D.local("08:10")), D.pickup("x2", ["r2"], D.local("08:12"))],
        # Spike vùng 161: bucket 08:20:00 có 1, bucket 08:20:15 có 3.
        [ride("s0", "08:20:01"), ride("s1", "08:20:16"), ride("s2", "08:20:17"), ride("s3", "08:20:18"),
         D.dropoff("x1", "r0", D.local("08:25"))],
        [D.pickup("x3", ["r3"], D.local("08:35")), D.dropoff("x1", "r1", D.local("08:40"))],
        [ride("A", "08:50", pickup_lat=40.75, pickup_lon=-73.98),
         ride("B", "08:50:05", pickup_lat=40.751, pickup_lon=-73.98)],
        [ride("later", "10:30")],  # watermark (trễ 1 giờ) qua 09:00
        [ride("last", "10:31")],
    ]
    directory.mkdir()
    base = time.time() - 600
    for index, events in enumerate(batches):
        path = directory / f"batch-{index:02d}.jsonl"
        path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
        os.utime(path, (base + index, base + index))  # Spark đọc theo mtime
    return directory


def stream_args(context, checkpoint, input_dir):
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D

    return [
        "--replay-id", D.REPLAY, "--source", "files", "--input-dir", input_dir,
        "--queries", "alerts,lifecycle,spikes,matching", "--batch-output", context["published"],
        "--checkpoint-root", checkpoint, "--zones", ZONES, "--spike-k", SPIKE_K, "--spike-m", SPIKE_M,
        "--extension-seconds", "120", "--initial-wait-seconds", "100000", "--clock-start", D.local("09:00"),
        "--master", "local[2]", "--conf", "spark.sql.shuffle.partitions=2",
    ]


def parse_output(stdout):
    """Cảnh báo in ra console (theo ID) và các dòng JSON của từng mục ``--- N <tên>`` cuối chạy."""
    alerts, sections, current = [], {}, None
    for line in stdout.splitlines():
        if line.startswith("ALERT key="):
            alerts.append(json.loads(line.split(" ", 2)[2]))
        elif line.startswith("--- "):
            current = line
            sections[current] = []
        elif current and line.startswith("{"):
            sections[current].append(json.loads(line))

    def section(text):
        return next((rows for title, rows in sections.items() if text in title), [])

    return alerts, section("ô đã ghi"), section("trip")


def alert_ids(alerts):
    return sorted(a.get("message_id") or a["alert_id"] for a in alerts)


def business_totals(windows):
    names = ("request_count", "pickup_trip_count", "dropoff_request_count", "completed_trip_count",
             "shared_trip_count", "is_final")
    return {(w["zone_id"], w["window_start"]): tuple(w.get(n) for n in names) for w in windows}


def scenario_stream(context):
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.service.client import DispatchClient

    work = context["work"]
    input_dir = context["input"] = write_stream_input(work / "stream-input")
    port = free_port()
    client = DispatchClient(f"http://127.0.0.1:{port}", timeout=30)
    service = Service(work, "stream", "run_stream.py", *stream_args(context, work / "ckpt-api", input_dir),
                      "--trigger", "2 seconds", "--api-port", port)
    try:
        as_of = D.at("09:00")

        def ready():
            zones = {z["zone_id"]: z for z in client.get_traffic(D.REPLAY, as_of)["zones"]}
            alerts = client.get_alerts(D.REPLAY, "2000-01-01T00:00:00+00:00")["alerts"]
            if {a["alert_type"] for a in alerts} != {"baseline_crossing", "demand_spike"}:
                return None
            if zones[161]["final_minutes"] != 60:
                return None
            if client.get_request(D.REPLAY, "A")["status"] != "proposed":
                return None
            return zones, alerts

        zones, alerts = service.wait_for(ready, "cảnh báo, view 60 phút và đề xuất A–B")

        for rid in "AB":
            mine = client.get_request(D.REPLAY, rid)
            done = client.submit_consent(D.REPLAY, rid, f"consent-{rid}", mine["version"], f"e2e-{rid}")
        trip = done["trip"]
        check(done["status"] == "dispatched" and (trip["trip_mode"], trip["request_ids"]) == ("shared", ["A", "B"]),
              f"đồng ý A, B: {done}")
        check(client.get_trip(D.REPLAY, trip["trip_id"])["trip"]["trip_id"] == trip["trip_id"], "get_trip")

        baseline_alerts = [a for a in alerts if a["alert_type"] == "baseline_crossing"
                           and a["zone_id"] == 161 and a["window_start"] == D.local("08:00")]
        check(len(baseline_alerts) == 1, f"cảnh báo baseline khung 08:00: {alerts}")
        conditions = baseline_alerts[0]["conditions"]
        check({(c["baseline_value"], c["publication_version"]) for c in conditions} == {(3.0, context["version"])}
              and len(conditions) == 2, f"điều kiện baseline: {conditions}")
        spikes = [a for a in alerts if a["alert_type"] == "demand_spike" and a["zone_id"] == 161]
        check([(a["previous_count"], a["current_count"]) for a in spikes] == [(1, 3)], f"spike: {spikes}")

        view = zones[161]
        check((view["pickup_trip_count_60m"], view["final_minutes"], view["coverage"]) == (3, 60, "complete"),
              f"view 60 phút: {view}")

        published_baselines = client.get_baselines(D.REPLAY, 161, D.at("08:00"))["baselines"]
        check(published_baselines["all_days"]["baseline_value"] == 3.0, f"baselines: {published_baselines}")
        trend = client.get_trend(D.REPLAY, 161, D.at("09:00"))["trend"]
        check(trend["status"] == "available" and len(trend["pairs"]) == 3, f"trend: {trend}")
        daily = client.get_daily_pickups(D.REPLAY, D.D)
        check(any(z["zone_id"] == 161 and z["average_pickup_trips"] == 1.5 for z in daily["rows"]),
              f"daily: {daily}")
        runs = client.get_batch_runs(D.SCOPE)["batch_runs"]
        check([r["batch_version"] for r in runs] == [context["version"]], f"batch-runs: {runs}")
    finally:
        stdout = service.stop()

    _, windows, trips = parse_output(stdout)
    final = [w for w in windows if w["window_start"] == D.local("08:45") and w["zone_id"] == 230]
    check(len(final) == 1 and final[0]["is_final"] and final[0]["request_count"] == 0
          and final[0]["pickup_trip_count"] == 0, f"dòng 0 của cửa sổ cuối đã chốt: {final}")
    shared = [t for t in trips if t["trip_mode"] == "shared"]
    check(len(shared) == 1 and shared[0]["request_ids"] == ["A", "B"], f"trip trong kho: {trips}")
    return {"alerts": len(alerts), "view_161_pickups_60m": view["pickup_trip_count_60m"],
            "final_minutes": view["final_minutes"], "shared_trip": shared[0]["request_ids"],
            "windows_written": len(windows)}


def scenario_restart(context):
    work = context["work"]
    once = ["--available-now"]
    runs = {}
    for label, checkpoint in (("first", "ckpt-restart"), ("same-checkpoint", "ckpt-restart"),
                              ("new-checkpoint", "ckpt-restart-2")):
        time.sleep(1)  # thế hệ writer của checkpoint mới là epoch giây
        stdout = run_script(work, f"restart-{label}", "run_stream.py",
                            *stream_args(context, work / checkpoint, context["input"]), *once)
        runs[label] = parse_output(stdout)
    alerts, windows, _ = runs["first"]
    ids, totals = alert_ids(alerts), business_totals(windows)
    check(len(ids) >= 2 and len(ids) == len(set(ids)), f"cảnh báo lần đầu: {ids}")
    again_alerts, again_windows, _ = runs["same-checkpoint"]
    check(again_alerts == [], f"cùng checkpoint phải không báo lại: {alert_ids(again_alerts)}")
    check(again_windows == [], f"cùng checkpoint phải không đếm lại: {again_windows}")
    new_alerts, new_windows, _ = runs["new-checkpoint"]
    check(alert_ids(new_alerts) == ids, f"ID cảnh báo khác: {alert_ids(new_alerts)} != {ids}")
    check(business_totals(new_windows) == totals, "tổng khác sau khi chạy lại cùng đầu vào")
    return {"alert_ids": len(ids), "windows": len(totals), "alerts_on_same_checkpoint": len(again_alerts),
            "windows_on_same_checkpoint": len(again_windows)}


# ---------------------------------------------------------------------------
# Kịch bản 4: API chỉ đọc
# ---------------------------------------------------------------------------
def scenario_read_api(context):
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.service.client import DispatchClient
    from nyc_taxi_pipeline.pipeline.stream.ride_matching import DispatchError

    port = free_port()
    url = f"http://127.0.0.1:{port}"
    client = DispatchClient(url, timeout=30)
    service = Service(context["work"], "read-api", "run_api.py", "--batch-output", context["published"],
                      "--api-port", port, "--master", "local[2]")
    try:
        runs = service.wait_for(lambda: client.get_batch_runs(D.SCOPE)["batch_runs"], "API chỉ đọc")
        check([r["batch_version"] for r in runs] == [context["version"]], f"batch-runs: {runs}")
        check(client.get_baselines(D.REPLAY, 161, D.at("08:00"))["baselines"]["all_days"]["baseline_value"] == 3.0,
              "baselines")
        check(client.get_trend(D.REPLAY, 161, D.at("09:00"))["trend"]["status"] == "available", "trend")
        check(client.get_daily_pickups(D.REPLAY, D.D)["rows"], "daily-pickups")
        try:
            client.get_alerts(D.REPLAY, "2000-01-01T00:00:00+00:00")
        except DispatchError as error:
            check(error.code == "not_available", f"mã lỗi: {error.code}")
        else:
            raise AssertionError("endpoint stream phải trả not_available")
        try:
            build_opener(ProxyHandler({})).open(
                f"{url}/replays/{D.REPLAY}/alerts?since=2000-01-01T00:00:00Z", timeout=30)
        except HTTPError as error:
            status = error.code
        check(status == 404, f"HTTP {status}")
    finally:
        service.stop()
    return {"batch_runs": len(runs), "stream_endpoint_status": status}


SCENARIOS = (
    ("1. admission → snapshot → batch", scenario_batch),
    ("2. stream + API", scenario_stream),
    ("3. chạy lại stream", scenario_restart),
    ("4. API chỉ đọc", scenario_read_api),
)


def main():
    environment = check_environment()
    started = time.monotonic()
    results = []
    with tempfile.TemporaryDirectory(prefix="pipeline-e2e-") as directory:
        context = {"work": Path(directory)}
        for name, scenario in SCENARIOS:
            begin = time.monotonic()
            try:
                detail = scenario(context)
                result = {"scenario": name, "status": "PASS", "detail": detail}
            except Exception as error:
                traceback.print_exc()
                result = {"scenario": name, "status": "FAIL", "error": f"{type(error).__name__}: {error}"[:4000]}
            result["seconds"] = round(time.monotonic() - begin, 1)
            results.append(result)
            shown = result.get("detail") or result["error"][:300]
            print(f"{result['status']} {name} ({result['seconds']}s) {json.dumps(shown, ensure_ascii=False)}",
                  flush=True)
    report = {
        "status": "passed" if all(r["status"] == "PASS" for r in results) else "failed",
        "mode": "local files, in-memory repositories",
        "environment": environment,
        "seconds": round(time.monotonic() - started, 1),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "scenarios": results,
    }
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{report['status'].upper()} sau {report['seconds']}s; báo cáo: {REPORT.relative_to(ROOT)}")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
