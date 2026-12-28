"""Mức 3 · Tải cao và soak: chạy runtime V2 thật (Admission → S1/S2 + intake/API → Q2 H3 → customer → pickup/dropoff → Batch).

Đường đi bắt buộc: raw topic → Admission → accepted → S1/S2 + intake/API → Q2 → customer/pickup/dropoff simulator →
Batch → đối soát. **Không dùng ``--fixture``** (chế độ đó tắt Q2). Nguồn là Parquet TLC tổng hợp (``synth_data.py``)
đi qua ``source.files`` → HDFS → manifest → ``iter_requests`` → ``publish_replay``, nên không cần internet.

Cách bơm tải: mật độ chuyến mỗi giây mô phỏng của Parquet quyết định tốc độ (``--source replay``);
với tốc độ cao dùng ``--source direct`` (mặc định khi > 10 req/s): tự phát vào raw topic, xem ``Feeder``. Đồng hồ giữ ``speed = 1`` trong lúc phát,
vì tốc độ cao làm thời hạn chờ 180 giây mô phỏng ngắn lại bấy nhiêu lần so với giờ thật và request hết hạn trước khi
Q2 kịp xử lý (đây chính là kịch bản "0 chuyến ghép" đã thấy). Sau khi phát xong, ``POST /simulation/speed`` đẩy nhanh
phần đồng hồ còn lại tới ``until`` để không phải chờ vô ích.

Profile: ``low`` (2 → 4 → 6 → 8 req/s), ``find`` (10 → 25 → 50 → 100 req/s, tìm mức bền vững), ``smoke`` (200 req/s × 2 phút), ``ramp`` (100 → 250 → 500 → 1000 req/s, mỗi bậc 3 phút), ``soak`` (``ramp`` rồi giữ
1000 req/s ``--minutes`` phút, mặc định 60), ``chaos`` (500 req/s, lần lượt kill q2, api và một worker S2), ``tiny`` (kiểm
máy móc, 30 req/s × 40 giây).

Chạy thử: ``python tests/pipeline/load_pipeline.py --profile tiny``
Kết quả: ``output/pipeline-tests/<run-id>/`` gồm ``samples.jsonl``, ``result.json``, ``report.md`` và log worker.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple
from uuid import uuid4

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
for path in (str(ROOT / "src"), str(ROOT), str(HERE)):
    if path not in sys.path:
        sys.path.insert(0, path)

OLTP_DSN = os.environ.get("POSTGRES_OLTP_DSN", "postgresql://postgres:postgres@postgres:5432/nyc_taxi")
OLAP_DSN = os.environ.get("POSTGRES_OLAP_DSN", "postgresql://postgres:postgres@analytics:5432/taxi_analytics")
os.environ.setdefault("POSTGRES_OLTP_DSN", OLTP_DSN)
os.environ.setdefault("POSTGRES_OLAP_DSN", OLAP_DSN)
SAMPLE_SECONDS = 10.0

RAMP = [(100, 180), (250, 180), (500, 180), (1000, 180)]


def profile_steps(name: str, minutes: float) -> List[Tuple[float, float]]:
    """Danh sách (chuyến/giây, số giây)."""
    if name == "tiny":
        return [(30, 40)]
    if name == "smoke":
        return [(200, 120)]
    if name == "low":
        return [(2, 180), (4, 180), (6, 180), (8, 180)]
    if name == "find":
        return [(10, 180), (25, 180), (50, 180), (100, 180)]
    if name == "ramp":
        return list(RAMP)
    if name == "soak":
        return list(RAMP) + [(1000, minutes * 60)]
    if name == "chaos":
        return [(500, 1200)]
    raise SystemExit(f"profile lạ: {name}")


# ---------------------------------------------------------------------------
# Kiểm tra môi trường
# ---------------------------------------------------------------------------
def meminfo_gb() -> float:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable"):
                return int(line.split()[1]) / 1024 / 1024
    except OSError:
        pass
    return float("inf")


def reachable(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=3):
            return True
    except OSError:
        return False


def preflight(steps, out_dir: Path) -> None:
    problems = []
    if sys.version_info[:2] != (3, 13):
        problems.append(f"cần Python 3.13, đang là {sys.version.split()[0]} (dùng service mvp)")
    for name, host, port in (("postgres", "postgres", 5432), ("analytics", "analytics", 5432), ("kafka", "kafka", 29092),
                             ("namenode", "namenode", 9870), ("datanode-1", "datanode-1", 9864)):
        if not reachable(host, port):
            problems.append(f"không nối được {name} ({host}:{port}); chạy: docker compose up -d --wait postgres analytics "
                            "kafka namenode datanode-1 datanode-2")
    trips = sum(rate * seconds for rate, seconds in steps)
    need_gb = max(2.0, trips * 4e-6)  # khoảng 4 KB mỗi chuyến cho Parquet, Kafka, HDFS và PostgreSQL
    free_disk = shutil.disk_usage(out_dir).free / 1e9
    if free_disk < need_gb:
        problems.append(f"ổ đĩa còn {free_disk:.1f} GB, cần khoảng {need_gb:.1f} GB cho {trips:,.0f} chuyến")
    if meminfo_gb() < 2.5:
        problems.append(f"RAM còn trống {meminfo_gb():.1f} GB, cần ít nhất 2,5 GB cho Spark (admission, s1, s2, batch)")
    if problems:
        print("DỪNG: môi trường chưa đủ:\n- " + "\n- ".join(problems), file=sys.stderr)
        raise SystemExit(3)


# ---------------------------------------------------------------------------
# Dữ liệu và cấu hình
# ---------------------------------------------------------------------------
def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def prepare(out_dir: Path, tag: str, steps, direct: bool = False) -> Dict[str, Any]:
    import yaml

    import synth_data as S

    data_dir = out_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    lookup, boundaries = S.write_zone_files(data_dir)
    parquet = data_dir / "yellow_tripdata_2025-01.parquet"
    # Phát trực tiếp: Parquet replay chỉ cần tồn tại hợp lệ (``publish_datasets`` đòi một tập replay), nên giữ rất nhỏ.
    counts = S.write_monthly_parquet(parquet, [(1, 1)] if direct else steps)
    start, end = S.replay_range(steps)
    port = free_port()
    settings = {
        "ingestion_config": str((ROOT / "configs/parallel.example.yaml").resolve()),
        "source": {"kind": "tlc_parquet", "source_id": "synthetic-load", "source_version": "2025-01",
                   "files": {"2025-01": str(parquet)}},
        "zones": {"zone_lookup": {"source_id": "synthetic-lookup", "source_version": "1", "source": str(lookup)},
                  "zone_boundaries": {"source_id": "synthetic-zones", "source_version": "1", "format": "geojson",
                                      "source": str(boundaries)}},
        "datasets": {"history": {"range_start": S.HISTORY_START.isoformat(), "range_end": S.HISTORY_END.isoformat()},
                     "replay": {"range_start": start, "range_end": end}},
        "clock": {"simulation_start": start, "speed": 1},
        "replay": {"scope_id": tag, "replay_id": tag, "coordinate_seed": 7},
        "baseline_scope_id": "history-" + tag,
        "kafka": {"topic": "raw." + tag, "accepted_topic": "accepted." + tag, "state_topic": "state." + tag,
                  "alerts_topic": "alerts." + tag, "partitions": 8, "trigger": "2 seconds",
                  "max_offsets_per_trigger": 20000},
        "archive": {"group_id": "archive." + tag},
        "api": {"port": port, "url": f"http://127.0.0.1:{port}"},
        "storage": {"root": f"/nyc-taxi-load-{tag}"},
        "spark": {"conf": {"spark.sql.shuffle.partitions": "8", "spark.ui.enabled": "false"}},
        "pool_sizes": {"admission": 3, "q1_s1": 4, "q1_s2": 4, "api": 8, "batch": 4, "outbox": 2, "q2": 2},
        "dispatch": {"batch_size": 1000},
    }
    config_path = out_dir / "load.yaml"
    config_path.write_text(yaml.safe_dump(settings), encoding="utf-8")
    if direct:
        counts = {**counts, "replay_rows": int(sum(rate * seconds for rate, seconds in steps))}
    return {"config": config_path, "port": port, "replay_start": start, "replay_end": end, "rows": counts,
            "until": end, "direct": direct}


# ---------------------------------------------------------------------------
# Lấy mẫu
# ---------------------------------------------------------------------------
def sql(dsn: str, statement: str, parameters=()):
    from helpers import sql_rows

    return sql_rows(dsn, statement, parameters)


def proc_table() -> Dict[int, Dict[str, Any]]:
    """Đọc /proc: pid → {ppid, cmd, rss_mb, ticks}."""
    table = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text().rsplit(")", 1)
            fields = stat[1].split()
            cmd = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "replace").strip()
            table[int(entry.name)] = {"ppid": int(fields[1]), "cmd": cmd, "ticks": int(fields[11]) + int(fields[12]),
                                      "rss_mb": int(fields[21]) * os.sysconf("SC_PAGE_SIZE") / 1e6}
        except (OSError, IndexError, ValueError):
            continue
    return table


def role_of(cmd: str) -> Optional[str]:
    if "run_dispatch_worker.py" in cmd:
        match = re.search(r"--role (\w+)", cmd)
        return match.group(1) if match else None
    for needle, name in (("run_q1.py s1", "s1"), ("run_q1.py s2", "s2"), ("run_admission.py", "admission"),
                         ("run_api.py", "api"), ("run_batch.py", "batch"), ("run_event_archive.py events", "archive_events"),
                         ("run_event_archive.py journal", "archive_journal"), ("run_mvp.py", "supervisor")):
        if needle in cmd:
            return name
    return None


def process_usage(table) -> Dict[str, Dict[str, float]]:
    """RSS (MB) và số tick CPU theo vai trò, cộng cả cây con (JVM của Spark)."""
    children: Dict[int, List[int]] = {}
    for pid, row in table.items():
        children.setdefault(row["ppid"], []).append(pid)
    usage: Dict[str, Dict[str, float]] = {}
    for pid, row in table.items():
        role = role_of(row["cmd"])
        if role is None or role == "supervisor" and "python" not in row["cmd"].split()[0]:
            continue
        stack, rss, ticks = [pid], 0.0, 0
        while stack:
            current = stack.pop()
            rss += table[current]["rss_mb"]
            ticks += table[current]["ticks"]
            stack.extend(children.get(current, []))
        slot = usage.setdefault(role, {"rss_mb": 0.0, "ticks": 0, "pids": 0})
        slot["rss_mb"] += rss
        slot["ticks"] += ticks
        slot["pids"] += 1
    return usage


class Sampler(threading.Thread):
    """Mỗi ``SAMPLE_SECONDS`` giây ghi một dòng ``samples.jsonl``: lag từng chặng, trạng thái điều phối, CPU/RAM."""

    def __init__(self, tag: str, config: dict, run_dir: Path, out_path: Path):
        super().__init__(daemon=True)
        self.tag, self.config, self.run_dir, self.out_path = tag, config, run_dir, out_path
        self.stop_event = threading.Event()
        self.samples: List[Dict[str, Any]] = []
        self._previous_ticks: Dict[str, int] = {}
        self._previous_at = time.time()
        self._kafka = None

    def _end_offsets(self, topic: str) -> int:
        from kafka import KafkaConsumer, TopicPartition

        if self._kafka is None:
            self._kafka = KafkaConsumer(bootstrap_servers=self.config["kafka"]["bootstrap_servers"], enable_auto_commit=False)
        partitions = self._kafka.partitions_for_topic(topic) or set()
        parts = [TopicPartition(topic, p) for p in partitions]
        return int(sum(self._kafka.end_offsets(parts).values())) if parts else 0

    def _group_lag(self, topic: str, group: str) -> Optional[int]:
        from kafka import KafkaConsumer, TopicPartition

        consumer = KafkaConsumer(bootstrap_servers=self.config["kafka"]["bootstrap_servers"], group_id=group,
                                 enable_auto_commit=False)
        try:
            parts = [TopicPartition(topic, p) for p in (consumer.partitions_for_topic(topic) or set())]
            if not parts:
                return None
            ends = consumer.end_offsets(parts)
            return sum(max(0, ends[tp] - (consumer.committed(tp) or 0)) for tp in parts)
        finally:
            consumer.close()

    def _worker_samples(self) -> Dict[str, Dict[str, Any]]:
        found = {}
        for path in self.run_dir.glob("*.log"):
            try:
                for line in reversed(path.read_text(encoding="utf-8", errors="replace").splitlines()[-40:]):
                    if line.startswith("{") and '"role"' in line:
                        found[path.stem] = json.loads(line)
                        break
            except (OSError, ValueError):
                continue
        return found

    def sample(self) -> Dict[str, Any]:
        kafka = self.config["kafka"]
        now = time.time()
        row: Dict[str, Any] = {"at": datetime.now(timezone.utc).isoformat(), "t": now}
        try:
            row["raw_end"] = self._end_offsets(kafka["topic"])
            row["accepted_end"] = self._end_offsets(kafka["accepted_topic"])
            row["state_end"] = self._end_offsets(kafka["state_topic"])
            row["alerts_end"] = self._end_offsets(kafka["alerts_topic"])
            row["lag_q2_state"] = self._group_lag(kafka["state_topic"], f"taxi.q2.v1.{self.tag}.{self.tag}")
            row["lag_intake"] = self._group_lag(kafka["accepted_topic"], f"taxi.intake.v1.{self.tag}.{self.tag}")
            row["lag_archive_events"] = self._group_lag(kafka["topic"], self.config.get("archive", {}).get("group_id", f"taxi-event-archive-v3.{self.tag}.{self.tag}"))
        except Exception as error:  # noqa: BLE001
            row["kafka_error"] = repr(error)[:120]
        try:
            row["admission_decisions"] = sql(OLTP_DSN, "SELECT count(*) AS n FROM mvp_state WHERE scope_id=%s AND kind='admission'",
                                             (self.tag,))[0]["n"]
            row["requests_registered"] = sql(OLTP_DSN, "SELECT count(*) AS n FROM ride_requests WHERE replay_id=%s", (self.tag,))[0]["n"]
            row["request_status"] = {r["status"]: r["n"] for r in sql(
                OLTP_DSN, "SELECT status, count(*) AS n FROM ride_requests WHERE replay_id=%s GROUP BY status", (self.tag,))}
            row["proposals"] = {r["status"]: r["n"] for r in sql(
                OLTP_DSN, "SELECT status, count(*) AS n FROM match_proposals WHERE replay_id=%s GROUP BY status", (self.tag,))}
            row["trips"] = {r["trip_mode"]: r["n"] for r in sql(
                OLTP_DSN, "SELECT trip_mode, count(*) AS n FROM trips WHERE replay_id=%s GROUP BY trip_mode", (self.tag,))}
            row["state_outbox_pending"] = sql(OLTP_DSN, "SELECT count(*) AS n FROM dispatch_state_outbox WHERE scope_id=%s",
                                              (self.tag,))[0]["n"]
            row["pickup_outbox_pending"] = sql(OLTP_DSN, "SELECT count(*) AS n FROM pickup_outbox WHERE replay_id=%s AND status<>'acked'",
                                               (self.tag,))[0]["n"]
            row["oltp_mb"] = sql(OLTP_DSN, "SELECT pg_database_size(current_database())/1048576 AS mb")[0]["mb"]
        except Exception as error:  # noqa: BLE001
            row["oltp_error"] = repr(error)[:120]
        try:
            row["receipts"] = {r["branch"]: r["n"] for r in sql(
                OLAP_DSN, "SELECT branch, count(*) AS n FROM q1_offset_receipt WHERE scope_id=%s AND replay_id=%s GROUP BY branch",
                (self.tag, self.tag))}
            row["olap_mb"] = sql(OLAP_DSN, "SELECT pg_database_size(current_database())/1048576 AS mb")[0]["mb"]
        except Exception as error:  # noqa: BLE001
            row["olap_error"] = repr(error)[:120]
        table = proc_table()
        usage = process_usage(table)
        elapsed = max(now - self._previous_at, 1e-6)
        hertz = os.sysconf("SC_CLK_TCK")
        row["processes"] = {}
        for role, slot in usage.items():
            before = self._previous_ticks.get(role)
            cpu = (slot["ticks"] - before) / hertz / elapsed * 100 if before is not None and slot["ticks"] >= before else None
            row["processes"][role] = {"rss_mb": round(slot["rss_mb"]), "cpu_pct": None if cpu is None else round(cpu),
                                      "pids": slot["pids"]}
            self._previous_ticks[role] = slot["ticks"]
        self._previous_at = now
        try:
            row["container_mem_mb"] = round(int(Path("/sys/fs/cgroup/memory.current").read_text()) / 1e6)
        except (OSError, ValueError):
            pass
        row["workers"] = self._worker_samples()
        return row

    def run(self) -> None:
        with self.out_path.open("a", encoding="utf-8") as handle:
            while not self.stop_event.is_set():
                started = time.monotonic()
                try:
                    row = self.sample()
                    self.samples.append(row)
                    handle.write(json.dumps(row, default=str) + "\n")
                    handle.flush()
                except Exception as error:  # noqa: BLE001
                    handle.write(json.dumps({"sampler_error": repr(error)[:200]}) + "\n")
                self.stop_event.wait(max(0.5, SAMPLE_SECONDS - (time.monotonic() - started)))


# ---------------------------------------------------------------------------
# Điều khiển runtime
# ---------------------------------------------------------------------------
class Feeder(threading.Thread):
    """Tự phát request vào raw topic với đúng mật độ của từng bậc (phương án 2 của prompt).

    Dùng ``TaxiPublisher`` của sản phẩm (kiểm sự kiện, khóa, JSON như replay) nhưng không đi qua ``publish_replay``:
    ``publish_replay`` chờ ``SharedClock.wait_until`` (đọc PostgreSQL mỗi 5 ms) nên bị chặn khi hệ thống bận và không đạt
    được tốc độ đặt. Runtime vẫn chạy nguyên: replay bị tắt bằng cách ghi sẵn dấu ``run/replay_done`` vào ``mvp_state``
    (``run_replay`` thấy dấu này thì thoát ngay), không sửa code.
    """

    def __init__(self, config: dict, tag: str, steps, sim_now: datetime):
        super().__init__(daemon=True)
        self.config, self.tag, self.steps, self.sim_now = config, tag, list(steps), sim_now
        self.sent = 0
        self.max_behind = 0.0
        self.error: Optional[str] = None
        self.finished_at: Optional[float] = None
        self.started_at: Optional[float] = None

    def run(self) -> None:
        import numpy as np

        import synth_data as S
        from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher

        rng = np.random.default_rng(11)
        publisher = TaxiPublisher.from_config(self.config)
        try:
            wall0 = time.monotonic()
            self.started_at = time.time()
            tick = 0
            for rate, seconds in self.steps:
                for _ in range(int(seconds)):
                    target = wall0 + tick
                    delay = target - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
                    else:
                        self.max_behind = max(self.max_behind, -delay)
                    n = int(rate)
                    pu_zone, do_zone = S._choose(rng, S.PICKUP_WEIGHTS, n), S._choose(rng, S.DROPOFF_WEIGHTS, n)
                    pu_lat, pu_lon = S._points(rng, pu_zone, n)
                    do_lat, do_lon = S._points(rng, do_zone, n)
                    duration = rng.uniform(300, 1500, n)
                    spread = rng.uniform(0, 1, n)
                    base = self.sim_now + timedelta(seconds=time.monotonic() - wall0)
                    for index in range(n):
                        at = (base - timedelta(seconds=float(spread[index]))).isoformat()
                        number = self.sent + index
                        publisher.send({
                            "schema_version": 2, "event_type": "ride_requested", "source_kind": "live",
                            "replay_id": self.tag, "scope_id": self.tag, "request_id": f"{self.tag}-r{number}",
                            "event_id": f"{self.tag}-e{number}", "event_at": at, "requested_at": at,
                            "source_file": "synthetic", "source_record_id": str(number),
                            "pickup_zone_id": int(pu_zone[index]), "dropoff_zone_id": int(do_zone[index]),
                            "source_duration_seconds": float(duration[index]), "pickup_lat": float(pu_lat[index]),
                            "pickup_lon": float(pu_lon[index]), "dropoff_lat": float(do_lat[index]),
                            "dropoff_lon": float(do_lon[index]), "coordinates_simulated": True,
                        })
                    self.sent += n
                    tick += 1
            publisher.producer.flush(timeout=120)
        except Exception as error:  # noqa: BLE001
            self.error = repr(error)[:300]
        finally:
            self.finished_at = time.time()
            publisher.producer.close(timeout=10)


def api_call(port: int, method: str, path: str, body=None, timeout=10):
    from helpers import http_call

    return http_call(f"http://127.0.0.1:{port}", method, path, body, timeout=timeout)


def wait_status(port: int, wanted: Sequence[str], timeout: float, supervisor: subprocess.Popen) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        if supervisor.poll() is not None:
            raise RuntimeError(f"supervisor thoát sớm (mã {supervisor.returncode})")
        try:
            result = api_call(port, "GET", "/simulation/status", timeout=5)
            if result.status == 200:
                last = result.json
                if last["status"] in wanted:
                    return last
        except Exception:  # noqa: BLE001
            pass
        time.sleep(2)
    raise TimeoutError(f"quá {timeout}s chờ trạng thái {wanted}; cuối cùng: {last and last['status']}")


def find_pids(needle: str) -> List[int]:
    return [pid for pid, row in proc_table().items() if needle in row["cmd"] and pid != os.getpid()
            and "python" in row["cmd"].split()[0]]


def run_load(args, steps, out_dir: Path, tag: str, info: Dict[str, Any]) -> Dict[str, Any]:
    run_dir = ROOT / "output" / "runs" / tag
    if info.get("direct"):
        from nyc_taxi_pipeline.ingestion.config import load_config as _load
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

        pre = ReplayStateStore.from_config(_load(info["config"]))
        pre.initialize()
        pre.put("run", [("replay_done", {"request_count": info["rows"]["replay_rows"], "source": "direct"}, None, None)])
    log = (out_dir / "supervisor.out").open("ab")
    env = dict(os.environ, PYTHONUNBUFFERED="1")
    supervisor = subprocess.Popen([sys.executable, str(ROOT / "scripts/run_mvp.py"), "--config", str(info["config"]),
                                   "--until", info["until"]], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, env=env)
    timeline: Dict[str, Any] = {"begin": time.time()}
    from nyc_taxi_pipeline.ingestion.config import load_config

    config = load_config(info["config"])
    sampler = None
    try:
        wait_status(info["port"], ("READY",), args.ready_timeout, supervisor)
        timeline["ready"] = time.time()
        sampler = Sampler(tag, config, run_dir, out_dir / "samples.jsonl")
        sampler.start()
        timeline["start"] = time.time()
        started = api_call(info["port"], "POST", "/simulation/start", {})
        if started.status != 200:
            raise RuntimeError(f"không bắt đầu được mô phỏng: {started}")
        total = sum(seconds for _, seconds in steps)
        feeder = None
        if info.get("direct"):
            status = api_call(info["port"], "GET", "/simulation/status").json
            feeder = Feeder(config, tag, steps, datetime.fromisoformat(status["now"]))
            feeder.start()
        timeline["steps"] = []
        cursor = timeline["start"]
        for rate, seconds in steps:
            timeline["steps"].append({"rate": rate, "begin": cursor, "end": cursor + seconds})
            cursor += seconds
        timeline["data_end"] = cursor
        chaos = list(chaos_plan(total)) if args.profile == "chaos" else []
        timeline["chaos"] = []
        sped_up = False
        deadline = timeline["start"] + total + args.drain_seconds + 1800
        while supervisor.poll() is None and time.time() < deadline:
            now = time.time()
            for item in list(chaos):
                if now >= timeline["start"] + item["at"]:
                    chaos.remove(item)
                    killed = [pid for pid in find_pids(item["needle"])]
                    for pid in killed[:1]:
                        os.kill(pid, signal.SIGKILL)
                    timeline["chaos"].append({"at": now, "target": item["name"], "killed": killed[:1]})
            if feeder is not None and feeder.finished_at and "feeder_done" not in timeline:
                timeline["feeder_done"] = feeder.finished_at
                timeline["sent"], timeline["feeder_error"] = feeder.sent, feeder.error
                timeline["feeder_max_behind_s"] = round(feeder.max_behind, 2)
            if not sped_up and now >= timeline["data_end"] + 30 and args.speed_up_tail:
                try:
                    replay_done = sql(OLTP_DSN, "SELECT count(*) AS n FROM mvp_state WHERE scope_id=%s AND kind='run' AND item_key='\"replay_done\"'",
                                      (tag,))[0]["n"]
                    if replay_done:
                        api_call(info["port"], "POST", "/simulation/speed", {"speed": 30})
                        timeline["speed_up"] = now
                        sped_up = True
                except Exception:  # noqa: BLE001
                    pass
            if now > timeline["data_end"] + args.drain_seconds and not args.no_drain_limit:
                timeline["drain_timeout"] = now
                break
            time.sleep(2)
        timeline["end"] = time.time()
        if feeder is not None and "sent" not in timeline:
            timeline["sent"], timeline["feeder_error"] = feeder.sent, feeder.error or "chưa phát xong"
            timeline["feeder_max_behind_s"] = round(feeder.max_behind, 2)
        timeline["supervisor_returncode"] = supervisor.poll()
    finally:
        if supervisor.poll() is None:
            supervisor.send_signal(signal.SIGINT)
            try:
                supervisor.wait(timeout=60)
            except subprocess.TimeoutExpired:
                supervisor.kill()
        if sampler is not None:
            sampler.stop_event.set()
            sampler.join(timeout=30)
        log.close()
    return {"timeline": timeline, "samples": sampler.samples if sampler else [], "run_dir": run_dir}


def chaos_plan(total: float):
    third = total / 4
    return [{"at": third, "name": "q2", "needle": "run_dispatch_worker.py --role q2"},
            {"at": 2 * third, "name": "api", "needle": "run_api.py"},
            {"at": 3 * third, "name": "s2", "needle": "run_q1.py s2"}]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--profile", choices=("tiny", "smoke", "low", "find", "ramp", "soak", "chaos"), default="tiny")
    parser.add_argument("--minutes", type=float, default=60.0, help="soak: số phút giữ 1000 req/s (mặc định 60)")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--ready-timeout", type=float, default=900.0)
    parser.add_argument("--drain-seconds", type=float, default=300.0, help="chờ drain sau khi ngừng bơm tải")
    parser.add_argument("--no-drain-limit", action="store_true")
    parser.add_argument("--no-speed-up-tail", dest="speed_up_tail", action="store_false")
    parser.add_argument("--strict-throughput", action="store_true", help="biến cảnh báo thông lượng thành lỗi")
    parser.add_argument("--skip-preflight", action="store_true")
    parser.add_argument("--source", choices=("auto", "replay", "direct"), default="auto",
                        help="replay: đường sản phẩm publish_replay; direct: tự phát vào raw topic (auto: direct khi > 10 req/s)")
    args = parser.parse_args(argv)
    steps = profile_steps(args.profile, args.minutes)
    run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-") + args.profile
    out_dir = ROOT / "output" / "pipeline-tests" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    if not args.skip_preflight:
        preflight(steps, out_dir)
    tag = "ld" + uuid4().hex[:10]
    print(f"[{run_id}] profile {args.profile}, tag {tag}, {sum(r * s for r, s in steps):,.0f} chuyến", flush=True)
    direct = args.source == "direct" or (args.source == "auto" and max(rate for rate, _ in steps) > 10)
    info = prepare(out_dir, tag, steps, direct=direct)
    print(f"[{run_id}] nguồn tải: {'phát trực tiếp vào raw topic' if direct else 'publish_replay của sản phẩm'}; "
          f"dữ liệu: {info['rows']}, replay {info['replay_start']} → {info['replay_end']}", flush=True)
    outcome = run_load(args, steps, out_dir, tag, info)
    from load_report import score_and_write

    return score_and_write(args, steps, out_dir, tag, info, outcome)


if __name__ == "__main__":
    raise SystemExit(main())
