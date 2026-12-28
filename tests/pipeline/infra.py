"""Dựng kho OLTP/OLAP thật và một "thế giới" điều phối riêng cho từng ca (mức 2).

Mỗi ca dùng ``replay_id``/``scope_id`` riêng, nên chạy lại nhiều lần trên cùng volume không giẫm lên nhau.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlsplit

import pytest

from helpers import BASE, T0, point_at, sql_rows
from conftest import KAFKA, OLAP_DSN, OLTP_DSN, ROOT

os.environ.setdefault("WAREHOUSE_POOL_SIZE", "8")
os.environ.setdefault("POSTGRES_OLTP_DSN", OLTP_DSN)
os.environ.setdefault("POSTGRES_OLAP_DSN", OLAP_DSN)

DROP = (40.70, -73.90)
_schema_ready: Dict[str, bool] = {}


def reachable(address: str) -> bool:
    host, _, port = address.partition(":")
    try:
        with socket.create_connection((host, int(port or 80)), timeout=3):
            return True
    except OSError:
        return False


def require_infra(*, kafka: bool = False) -> None:
    """Bỏ qua (kèm hướng dẫn) khi chạy ngoài mạng compose."""
    for name, dsn in (("postgres", OLTP_DSN), ("analytics", OLAP_DSN)):
        parts = urlsplit(dsn)
        if not reachable(f"{parts.hostname}:{parts.port or 5432}"):
            pytest.skip(f"không nối được {name} ({parts.hostname}:{parts.port}); chạy: docker compose up -d --wait "
                        "postgres analytics kafka rồi docker compose run --rm -T mvp python -m pytest tests/pipeline -m infra")
    if kafka and not reachable(KAFKA.split(",")[0]):
        pytest.skip(f"không nối được Kafka {KAFKA}")


def init_oltp() -> None:
    if _schema_ready.get("oltp"):
        return
    from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

    store = ReplayStateStore(OLTP_DSN, "schema", "schema")
    store.role = "oltp"
    store.initialize()
    _schema_ready["oltp"] = True


def init_olap() -> None:
    if _schema_ready.get("olap"):
        return
    from nyc_taxi_pipeline.warehouse.connection import read_sql, transaction
    from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute

    store = ReplayStateStore(OLAP_DSN, "schema", "schema")
    store.role = "olap"
    store.initialize()
    with transaction(OLAP_DSN) as conn:
        execute(conn, "SELECT pg_advisory_xact_lock(528400917)")
        execute(conn, read_sql("q1.sql"))
    _schema_ready["olap"] = True


def olap_store(tag: str):
    from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

    init_olap()
    store = ReplayStateStore(OLAP_DSN, f"s{tag}", f"s{tag}")
    store.role = "olap"
    return store


# ---------------------------------------------------------------------------
# Thế giới điều phối
# ---------------------------------------------------------------------------
def request_spec(rid: str, *, pickup: Tuple[float, float] = BASE, dropoff: Tuple[float, float] = DROP, zone: int = 161,
                 duration: float = 600.0, requested_at: Optional[datetime] = None, eligible: bool = True) -> Dict[str, Any]:
    return {"rid": rid, "pickup": pickup, "dropoff": dropoff, "zone": zone, "duration": duration,
            "requested_at": requested_at or T0, "eligible": eligible}


class World:
    """Một replay riêng trên kho OLTP thật, kèm ``DispatchService`` (Single-Writer, ``target=True``)."""

    INITIAL_WAIT = 180
    EXTENSION = 120

    def __init__(self, tag: str, *, solo_window: float = 1, replay: Optional[str] = None):
        from nyc_taxi_pipeline.pipeline.service import api as A
        from nyc_taxi_pipeline.pipeline.stream import ride_matching as M
        from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

        init_oltp()
        self.tag = tag
        self.replay = self.scope = replay or f"w{tag}"
        self.store = ReplayStateStore(OLTP_DSN, self.scope, self.replay)
        self.store.role = "oltp"
        self.clock = M.FixedClock(T0 + timedelta(seconds=5))
        self.repository = DispatchRepository(self.store, target=True, solo_priority_window_seconds=solo_window)
        self.config = M.MatchingConfig(extension_duration=timedelta(seconds=self.EXTENSION),
                                       initial_wait=timedelta(seconds=self.INITIAL_WAIT))
        self.service = A.DispatchService(self.repository, self.clock, self.config)
        self.server = None
        self._thread = None

    # -- dữ liệu vào, đúng đường intake của worker -------------------------------------------------
    def add(self, *specs: Dict[str, Any]) -> None:
        from nyc_taxi_pipeline.pipeline.dispatch_worker import intake_batch

        events = []
        for spec in specs:
            events.append({
                "event_type": "ride_requested", "replay_id": self.replay, "scope_id": self.scope,
                "request_id": spec["rid"], "requested_at": spec["requested_at"].isoformat(),
                "pickup_zone_id": spec["zone"], "pickup_lat": spec["pickup"][0], "pickup_lon": spec["pickup"][1],
                "dropoff_zone_id": 230, "dropoff_lat": spec["dropoff"][0], "dropoff_lon": spec["dropoff"][1],
                "source_duration_seconds": spec["duration"], "match_eligible": spec["eligible"],
                "match_ineligible_reason": None,
            })
        intake_batch(self.repository, events, timedelta(seconds=self.INITIAL_WAIT))

    def add_near(self, *ids: str, step_m: float = 60.0) -> None:
        self.add(*[request_spec(rid, pickup=point_at(*BASE, step_m * i, 0.0), requested_at=T0 + timedelta(seconds=i))
                   for i, rid in enumerate(ids)])

    # -- đọc nhanh ------------------------------------------------------------------------------
    def request(self, rid: str) -> Dict[str, Any]:
        return self.repository.get_request(self.replay, rid)

    def version(self, rid: str) -> int:
        return self.request(rid)["version"]

    def versions(self, *ids: str) -> Dict[str, int]:
        return {rid: self.version(rid) for rid in ids}

    def reserve(self, a: str, b: str, key: str, versions: Optional[Dict[str, int]] = None) -> Dict[str, Any]:
        return self.service.reserve_candidate(self.replay, a, b, versions or self.versions(a, b), key)

    def pending_proposal(self, rid: str) -> Optional[Dict[str, Any]]:
        rows = sql_rows(OLTP_DSN, """SELECT proposal_id, version, solo_until FROM match_proposals
            WHERE replay_id = %s AND status = 'pending' AND %s IN (request_a_id, request_b_id)""", (self.replay, rid))
        return rows[0] if rows else None

    def advance(self, seconds: float) -> datetime:
        return self.clock.advance(seconds)

    def sql(self, statement: str, parameters: Sequence = ()) -> List[Dict[str, Any]]:
        return sql_rows(OLTP_DSN, statement, parameters)

    # -- HTTP -------------------------------------------------------------------------------------
    def serve(self) -> str:
        """Mở API HTTP đúng như ``run_api.create_postgres_server`` (topology parallel)."""
        import threading

        from nyc_taxi_pipeline.pipeline.stream.demand_spikes import InMemorySpikeRepository
        from scripts.run_api import create_postgres_server

        config = {"topology": "parallel", "hyperparameters": {
            "solo_priority_window_seconds": 1, "extension_duration_seconds": self.EXTENSION,
            "initial_wait_seconds": self.INITIAL_WAIT}}
        self.server = create_postgres_server(config, self.store, host="127.0.0.1", port=0,
                                             repository=InMemorySpikeRepository(), clock=self.clock)
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self._thread.join(timeout=10)
            self.server = None


# ---------------------------------------------------------------------------
# Chạy thật các process con (api có intake nhúng, outbox, q2…) qua Kafka
# ---------------------------------------------------------------------------
def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class LiveStack:
    """Một replay riêng gồm các process con giống ``parallel_runtime.commands()``: ``api``, ``outbox``, ``q2``…

    Topic riêng theo ``tag``. ``shared_clock=True`` dựng ``SharedClock`` (RUNNING, tùy chọn ``until``).
    """

    def __init__(self, tag, log_dir, *, roles=("api", "outbox", "q2"), speed=1.0, shared_clock=False, until_seconds=None,
                 partitions=2, hyper=None, pool=4, defer_clock=False):
        import yaml

        from nyc_taxi_pipeline.ingestion.config import load_config

        self.tag, self.roles, self.pool = tag, tuple(roles), pool
        self.defer_clock = defer_clock
        self.log_dir = log_dir / f"live-{tag}"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.port = free_port()
        self.start_at = datetime.now(timezone.utc)
        settings = {
            "ingestion_config": str((ROOT / "configs/parallel.example.yaml").resolve()),
            "replay": {"scope_id": tag, "replay_id": tag},
            "clock": {"simulation_start": self.start_at.isoformat(), "wall_start": self.start_at.isoformat(),
                      "speed": speed},
            "kafka": {"topic": "raw." + tag, "accepted_topic": "accepted." + tag, "state_topic": "state." + tag,
                      "alerts_topic": "alerts." + tag, "partitions": partitions},
            "api": {"port": self.port, "url": f"http://127.0.0.1:{self.port}"},
        }
        if hyper:
            settings["hyperparameters"] = hyper
        self.config_path = self.log_dir / "config.yaml"
        self.config_path.write_text(yaml.safe_dump(settings), encoding="utf-8")
        self.config = load_config(self.config_path)
        self.shared_clock, self.speed = shared_clock, speed
        self.until = None if until_seconds is None else self.start_at + timedelta(seconds=until_seconds)
        self.processes = {}
        self._logs = {}
        self.sent_at = {}
        self.clock = None

    # -- khởi động -----------------------------------------------------------------------------
    def start(self, *, wait_api: float = 90.0) -> "LiveStack":
        from nyc_taxi_pipeline.ingestion.kafka_publisher import prepare_topics
        from nyc_taxi_pipeline.shared.clock import SharedClock
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

        init_oltp()
        self.store = ReplayStateStore.from_config(self.config)
        self.store.initialize()
        prepare_topics(self.config["kafka"])
        if self.shared_clock:
            self.clock = SharedClock(self.store)
            self.clock.initialize(self.start_at, float(self.speed), [*self.roles, "test"], self.until)
            self.clock.ready([*self.roles, "test"])  # READY: worker đứng chờ cho tới khi gọi start_clock()
        for role in self.roles:
            self.spawn(role)
        if "api" in self.roles:
            from helpers import http_call

            wait_until(lambda: http_call(f"http://127.0.0.1:{self.port}", "GET", f"/replays/{self.tag}/requests/none",
                                         timeout=3).status == 404 and self.alive("api"),
                       timeout=wait_api, interval=1.0, what="API khởi động")
        if self.clock is not None and not self.defer_clock:
            self.clock.command("start")
        return self

    def start_clock(self) -> None:
        self.clock.command("start")

    def spawn(self, role: str) -> subprocess.Popen:
        script = ["scripts/run_api.py", "--api-port", str(self.port), "--dispatch"] if role == "api" else [
            "scripts/run_dispatch_worker.py", "--role", role]
        handle = open(self.log_dir / f"{role}.log", "ab")
        self._logs[role] = handle
        env = dict(os.environ, PYTHONUNBUFFERED="1", WAREHOUSE_POOL_SIZE=str(self.pool))
        process = subprocess.Popen([sys.executable, str(ROOT / script[0]), *script[1:], "--config", str(self.config_path)],
                                   cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT, env=env)
        self.processes[role] = process
        return process

    def alive(self, role: str) -> bool:
        return self.processes[role].poll() is None

    def kill(self, role: str, sig=signal.SIGKILL) -> None:
        process = self.processes[role]
        process.send_signal(sig)
        process.wait(timeout=30)

    def assert_alive(self) -> None:
        dead = {role: p.returncode for role, p in self.processes.items() if p.poll() is not None}
        assert not dead, f"process đã thoát: {dead}\n" + "\n".join(self.tail(role) for role in dead)

    def tail(self, role: str, lines: int = 25) -> str:
        path = self.log_dir / f"{role}.log"
        text = path.read_text(encoding="utf-8", errors="replace").splitlines()[-lines:] if path.exists() else []
        return f"--- {role}.log\n" + "\n".join(text)

    # -- dữ liệu ---------------------------------------------------------------------------------
    def event(self, rid, pickup, dropoff, *, requested_at=None, zone=161, duration=600, eligible=True):
        return {"event_type": "ride_requested", "scope_id": self.tag, "replay_id": self.tag, "request_id": rid,
                "requested_at": (requested_at or datetime.now(timezone.utc)).isoformat(), "pickup_zone_id": zone,
                "dropoff_zone_id": 230, "pickup_lat": pickup[0], "pickup_lon": pickup[1], "dropoff_lat": dropoff[0],
                "dropoff_lon": dropoff[1], "source_duration_seconds": duration, "match_eligible": eligible}

    def send(self, events, *, partitions=None) -> None:
        from kafka import KafkaProducer

        producer = KafkaProducer(bootstrap_servers=self.config["kafka"]["bootstrap_servers"], acks="all", linger_ms=5)
        try:
            futures = []
            for index, event in enumerate(events):
                partition = None if partitions is None else index % partitions
                futures.append(producer.send(self.config["kafka"]["accepted_topic"],
                                             key=event["request_id"].encode(), value=json.dumps(event).encode(),
                                             partition=partition))
                self.sent_at[event["request_id"]] = time.time()
            for future in futures:
                future.get(timeout=60)
        finally:
            producer.close()

    def proposals(self):
        return sql_rows(OLTP_DSN, """SELECT proposal_id, request_a_id, request_b_id, status, version,
            extract(epoch FROM created_at) AS created FROM match_proposals WHERE replay_id = %s""", (self.tag,))

    def state_lag(self) -> int:
        """Số record trên state topic mà nhóm của q2 chưa commit."""
        from kafka import KafkaConsumer, TopicPartition

        topic = self.config["kafka"]["state_topic"]
        consumer = KafkaConsumer(bootstrap_servers=self.config["kafka"]["bootstrap_servers"],
                                 group_id=f"taxi.q2.v1.{self.tag}.{self.tag}", enable_auto_commit=False)
        try:
            parts = [TopicPartition(topic, p) for p in (consumer.partitions_for_topic(topic) or [])]
            ends = consumer.end_offsets(parts)
            return sum(max(0, ends[tp] - (consumer.committed(tp) or 0)) for tp in parts)
        finally:
            consumer.close()

    def stop(self) -> None:
        for role, process in self.processes.items():
            if process.poll() is None:
                process.terminate()
        for role, process in self.processes.items():
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        for handle in self._logs.values():
            handle.close()


def wait_until(condition, timeout: float = 30.0, interval: float = 0.2, what: str = "điều kiện"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = condition()
            if value:
                return value
        except Exception as error:  # noqa: BLE001
            last = error
        time.sleep(interval)
    raise TimeoutError(f"quá {timeout}s chờ {what} (lỗi cuối: {last!r})")


if __name__ == "__main__":
    require_infra()
    world = World("selftest")
    world.add_near("A", "B")
    print(world.request("A"))
