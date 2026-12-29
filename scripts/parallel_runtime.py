"""Supervise independent consumers. Kafka offsets and SQL receipts survive process restarts."""
import json
import logging
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from kafka import KafkaConsumer, TopicPartition

from nyc_taxi_pipeline.ingestion.kafka_publisher import prepare_topics, wait_for_topic_partitions
from nyc_taxi_pipeline.ingestion.hdfs_store.manifest import publish_datasets
from nyc_taxi_pipeline.parallel_cutoff import enqueue_final_correction, publish_ready_stream_windows, seal, writers_ready
from nyc_taxi_pipeline.replay_coordinator import WINDOW
from nyc_taxi_pipeline.shared.clock import SharedClock
from nyc_taxi_pipeline.warehouse.connection import transaction, read_sql
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, rows
from nyc_taxi_pipeline.warehouse.zone_loader import replay_zones

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger(__name__)


def commands(config, path):
    args = ["--config", str(path)]
    yield "admission", ["run_admission.py", *args]
    # V2: S1 and S2 run directly as independent Spark Structured Streaming jobs on taxi.accepted.v1 (no q1_query).
    for role in ("s1", "s2"):
        yield "q1_" + role, ["run_q1.py", role, *args]
    for mode in ("events", "journal"):
        yield "archive_" + mode, ["run_event_archive.py", mode, *args]
    # V2: intake is embedded inside the Single-Writer Dispatch Service (api).
    # Fixture replays supply their own pickup/dropoff lifecycle events, so skip synthetic dispatch simulators
    # while keeping `outbox` to drain `dispatch_state_outbox` rows written by the ride_requests trigger.
    if config.get("replay", {}).get("fixture_path"):
        roles = ["outbox"]
    else:
        roles = ["q2", "outbox"]
        if config["mode"] == "demo":
            roles.extend(("pickup", "dropoff", "customer"))
    for role in roles:
        yield role, ["run_dispatch_worker.py", "--role", role, *args]
    yield "api", ["run_api.py", "--dispatch", "--api-host", config["api"]["host"],
                  "--api-port", str(config["api"]["port"]), *args]
    yield "batch", ["run_batch.py", "watch", *args, "--interval-seconds", "5"]


def stop_worker(worker):
    if worker.poll() is None:
        worker.terminate()
        try:
            worker.wait(timeout=10)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait()


def raw_ranges(consumer, parts, beginnings):
    ends = consumer.end_offsets(parts)
    return [dict(topic=p.topic, partition=p.partition, offset_start=beginnings[str(p.partition)],
                 offset_end=end) for p, end in ends.items() if end > beginnings[str(p.partition)]]


def drained(ops, analytics, spans, policy, now, *, wait_for_q2=False):
    """Stop at the current instant, drain received events, leave future schedules durable."""
    if wait_for_q2 and not (ops.get("worker_status", "q2_drain") or {}).get("finished"):
        return False
    with transaction(ops.dsn) as conn:
        busy = rows(conn, """
            SELECT EXISTS (SELECT FROM dispatch_state_outbox WHERE scope_id=%s)
              OR EXISTS (SELECT FROM pickup_outbox WHERE replay_id=%s AND status<>'acked')
              OR EXISTS (SELECT FROM match_proposals WHERE replay_id=%s AND status='pending' AND solo_until<%s)
              OR EXISTS (SELECT FROM mvp_state a WHERE scope_id=%s AND kind='admission'
                  AND payload->'accepted_payload'->>'event_type'='ride_requested'
                  AND NOT EXISTS (SELECT FROM ride_requests r WHERE r.replay_id=%s
                      AND r.request_id=a.payload->'accepted_payload'->>'request_id'))
              OR EXISTS (SELECT FROM mvp_state w WHERE scope_id=%s AND kind='worker_status'
                  AND item_key='"dropoff"' AND coalesce((payload->>'due_pending')::int, 0) > 0) AS pending
        """, (ops.scope_id, ops.replay_id, ops.replay_id, now,
              ops.scope_id, ops.replay_id, ops.scope_id))[0]["pending"]
    return not busy and writers_ready(ops, analytics, spans, policy)


@contextmanager
def run_logs(replay_id):
    directory = ROOT / "output" / "runs" / replay_id
    directory.mkdir(parents=True, exist_ok=True)
    with closing(logging.FileHandler(directory / "supervisor.log", encoding="utf-8")) as handler:
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger = logging.getLogger()
        logger.addHandler(handler)
        try:
            LOG.info("Worker logs: %s", directory)
            yield directory
        except Exception:
            LOG.exception("Supervisor failed")
            raise
        finally:
            logger.removeHandler(handler)


def write_summary(directory, ops, analytics, clock, failures, elapsed, *, batch_v3=False):
    from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository

    summary = dict(replay_id=ops.replay_id, scope_id=ops.scope_id, elapsed_seconds=round(elapsed, 3),
                   clock=clock.status() if clock else None, restarts=failures)
    if clock is not None:
        q2_drain = ops.get("worker_status", "q2_drain")
        if q2_drain:
            summary["q2_drain"] = q2_drain
    finished = analytics.get("run", "batch_replay_finished") if batch_v3 else None
    if finished:
        summary["draining_seconds"] = round(
            (datetime.now(timezone.utc) - datetime.fromisoformat(finished["at"])).total_seconds(), 3)
    correction = analytics.get("batch_correction_request", "final") if batch_v3 else None
    if correction:
        summary["batch_correction"] = correction
    with transaction(ops.dsn) as conn:
        summary["admission"] = rows(conn, """
            SELECT payload->>'decision' AS decision,payload->>'reason' AS reason,count(*) AS total
            FROM mvp_state WHERE scope_id=%s AND kind='admission' GROUP BY 1,2 ORDER BY 1,2
        """, (ops.scope_id,))
        summary["requests"] = rows(conn, """
            SELECT status,count(*) AS total,sum(extension_count) AS extensions
            FROM ride_requests WHERE replay_id=%s GROUP BY status ORDER BY status
        """, (ops.replay_id,))
        summary["trips"] = rows(conn, """
            SELECT trip_mode,status,count(*) AS total FROM trips WHERE replay_id=%s
            GROUP BY 1,2 ORDER BY 1,2
        """, (ops.replay_id,))
        summary["backlog"] = rows(conn, """
            SELECT (SELECT count(*) FROM dispatch_state_outbox WHERE scope_id=%s) AS state_outbox,
                (SELECT count(*) FROM pickup_outbox WHERE replay_id=%s AND status<>'acked') AS pickups
        """, (ops.scope_id, ops.replay_id))[0]
    with transaction(analytics.dsn) as conn:
        summary["batches"] = rows(conn, """
            SELECT cutoff, publication_status, extract(epoch FROM published_at-created_at)::float AS seconds
            FROM batch_runs WHERE scope_id=%s AND replay_id=%s ORDER BY cutoff
        """, (ops.scope_id, ops.replay_id))
        summary["batch_windows"] = rows(conn, """
            SELECT o.event_at AS cutoff,o.payload->>'observed_at' AS observed_at,
                   c.snapshot_spec->>'committed_at' AS committed_at,
                   p.payload->>'reason' AS pending_reason,j.status AS job_status,
                   j.attempt,j.started_at,j.staged_at,j.published_at,q.frozen_at,m.payload AS archive,
                   extract(epoch FROM (c.snapshot_spec->>'committed_at')::timestamptz
                                 - (o.payload->>'observed_at')::timestamptz)::float AS snapshot_wait_seconds,
                   extract(epoch FROM j.started_at-(c.snapshot_spec->>'committed_at')::timestamptz)::float AS worker_wait_seconds,
                   extract(epoch FROM j.staged_at-j.started_at)::float AS compute_seconds,
                   extract(epoch FROM j.published_at-j.staged_at)::float AS publish_seconds,
                   extract(epoch FROM q.frozen_at-(c.snapshot_spec->>'committed_at')::timestamptz)::float AS stream_wait_seconds
            FROM mvp_state o LEFT JOIN mvp_cutoffs c ON c.scope_id=o.scope_id AND c.cutoff=o.event_at
            LEFT JOIN batch_cutoff_work j ON j.scope_id=o.scope_id AND j.cutoff=o.event_at
            LEFT JOIN q1_publication q ON q.scope_id=o.scope_id AND q.cutoff=o.event_at
            LEFT JOIN mvp_state p ON p.scope_id=o.scope_id AND p.event_at=o.event_at AND p.kind='batch_snapshot_pending'
            LEFT JOIN mvp_state m ON m.scope_id=o.scope_id AND m.event_at=o.event_at AND m.kind='batch_archive_metrics'
            WHERE o.scope_id=%s AND o.kind='batch_window_observed' ORDER BY o.event_at
        """, (ops.scope_id,)) if batch_v3 else []
    published = [b for b in summary["batches"] if b["publication_status"] == "published"]
    if published:
        repository = StreamRepository(analytics, None)
        statuses = {}
        for batch in published:
            cutoff = batch["cutoff"]
            if cutoff not in statuses:
                result = repository.read_reconciliation(ops.scope_id, cutoff - WINDOW)
                statuses[cutoff] = result["reconciliation_status"]
            batch["reconciliation_status"] = statuses[cutoff]
        summary["last_window"] = {k: result[k] for k in ("window_start", "reconciliation_status", "global")}
    (directory / "summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    LOG.info("Requests %s, trips %s, backlog %s", summary["requests"], summary["trips"], summary["backlog"])


def floor_window(instant):
    return instant.replace(minute=instant.minute // 15 * 15, second=0, microsecond=0)


def coverage_start(start):
    aligned = floor_window(start)
    return aligned if aligned == start else aligned + WINDOW


def pending_windows(analytics, first, end):
    """A successful later batch does not cover a failed earlier publication."""
    last = floor_window(end)
    if last <= first:
        return 0
    with transaction(analytics.dsn) as conn:
        return rows(conn, """
            SELECT count(*) AS pending
            FROM generate_series(%s::timestamptz,%s::timestamptz,interval '15 minutes') AS t(cutoff)
            WHERE NOT EXISTS (SELECT 1 FROM batch_runs b
                WHERE b.scope_id=%s AND b.replay_id=%s AND b.cutoff=t.cutoff
                  AND b.publication_status='published')
        """, (first + WINDOW, last, analytics.scope_id, analytics.replay_id))[0]["pending"]


def run(config, path, start, manifest, until, *, auto_start=False):
    from scripts.run_mvp import run_replay

    if config["mode"] not in ("demo","live"):
        raise ValueError("parallel mode must be demo or live")
    separate_reconciliation = config.get("batch", {}).get("separate_reconciliation", False)
    fixture_path = config.get("replay", {}).get("fixture_path")
    fixture = ROOT / fixture_path if fixture_path else None
    operational = ReplayStateStore.from_config(config)
    analytical = ReplayStateStore.from_config(config,role="olap")
    if operational.dsn == analytical.dsn:
        raise ValueError("Parallel workers require separate OLTP and OLAP databases")
    operational.initialize()
    analytical.initialize()
    with transaction(analytical.dsn) as conn:
        execute(conn,read_sql("q1.sql"))
    LOG.info("Preparing Kafka topics for replay %s", operational.replay_id)
    prepare_topics(config["kafka"])
    args = ["--config",str(path)]
    started = time.monotonic()
    with operational.stream_owner(), run_logs(operational.replay_id) as directory, ExitStack() as stack:
        kafka = config["kafka"]
        consumer = stack.enter_context(closing(KafkaConsumer(bootstrap_servers=kafka["bootstrap_servers"],
                                                            enable_auto_commit=False)))
        topic_timeout = kafka.get("topic_ready_timeout_seconds", kafka.get("ack_timeout_seconds", 30))
        parts = wait_for_topic_partitions(consumer, kafka["topic"], timeout_seconds=topic_timeout)
        if config["mode"] == "live":
            saved = operational.get("run","launch")
            current = datetime.now(timezone.utc)
            start = (datetime.fromisoformat(saved["identity"]["start"]) if saved else
                     current.replace(minute=current.minute // 15 * 15,second=0,microsecond=0))
        identity = {"replay_id":operational.replay_id,"topic":kafka["topic"],"policy":config["admission_policy_version"],
                    "start":start.isoformat(),"mode":config["mode"],"partitions":[p.partition for p in parts]}
        launch = operational.get("run","launch")
        if launch and (launch["identity"] != identity or manifest and launch["manifest"] != manifest):
            raise ValueError("Scope already pinned to a different launch")
        first_launch = not launch
        if first_launch:
            if fixture:
                from scripts.fixture_inputs import prepare
                manifest = prepare(fixture, directory, analytical, config["business_timezone"])
            elif not manifest:
                LOG.info("Preparing and verifying HDFS datasets...")
                manifest = publish_datasets(config)["manifest_uri"]
            beginnings = consumer.beginning_offsets(parts)
            launch = {"manifest":manifest,"identity":identity,
                      "beginnings":{str(p.partition):n for p,n in beginnings.items()}}

        # Keep the clock and raw replay exact, but publish only whole windows.
        first = coverage_start(start)
        LOG.info("Preparing baseline before worker startup")
        baseline_cmd = [sys.executable, str(ROOT / "scripts/run_batch.py"), "baseline", *args,
                        "--manifest", launch["manifest"], "--cutoff", floor_window(start).isoformat()]
        baseline_started = time.monotonic()
        with (directory / "baseline.log").open("a") as output:
            baseline_proc = subprocess.Popen(baseline_cmd, stdout=output, stderr=subprocess.STDOUT)
            next_heartbeat = baseline_started + 20
            while True:
                try:
                    code = baseline_proc.wait(timeout=1)
                    break
                except subprocess.TimeoutExpired:
                    if time.monotonic() >= next_heartbeat:
                        LOG.info("Preparing baseline... (%.0fs elapsed)", time.monotonic() - baseline_started)
                        next_heartbeat = time.monotonic() + 20
        if code != 0:
            raise subprocess.CalledProcessError(code, baseline_cmd)
        LOG.info("Baseline ready in %.1fs", time.monotonic() - baseline_started)
        if first_launch:
            operational.put("run",[("launch",launch,None,None)])
        analytical.put("run",[("launch",launch,None,None)])
        if separate_reconciliation:
            analytical.put("run", [("batch_bounds", {"first": first.isoformat(),
                            "end": until.isoformat() if until else None}, first, None)], replace=True)
        zones = replay_zones(analytical.dsn,config)
        workers = {}
        invocations = dict(commands(config,path))
        demo = config["mode"] == "demo"
        clock = SharedClock(operational) if demo else None
        env = dict(os.environ, TAXI_LOG_DIR=str(directory), PYTHONUNBUFFERED="1")
        if demo:
            ready_dir = Path(stack.enter_context(TemporaryDirectory(prefix="taxi-ready-")))
            env["TAXI_READY_DIR"] = str(ready_dir)
            clock.initialize(start, config["clock"]["speed"], [*invocations, "replay"], until)
        previous_ready = set()
        frontier = None

        def advance(through):
            nonlocal frontier
            frontier = through

        def spawn(name):
            command = list(invocations[name])
            if name == "batch":
                command += ["--range-start",first.isoformat()]
            with (directory / f"{name}.log").open("a") as output:
                worker = subprocess.Popen([sys.executable,str(ROOT/"scripts"/command[0]),*command[1:]],
                                          stdout=output, stderr=subprocess.STDOUT,
                                          env={**env,"WAREHOUSE_POOL_SIZE":str(config.get("pool_sizes",{}).get(name,4))})
            stack.callback(stop_worker,worker)
            workers[name] = worker
        failures = {}
        retry_at = {}
        for name in invocations:
            spawn(name)
        stop = threading.Event()
        pool = stack.enter_context(ThreadPoolExecutor(1))
        stack.callback(stop.set)
        replay = (pool.submit(run_replay,config,operational,clock,launch["manifest"],stop,advance,until)
                  if demo else None)
        with transaction(analytical.dsn) as conn:
            last = rows(conn,"SELECT max(cutoff) AS cutoff FROM mvp_cutoffs WHERE scope_id=%s",(analytical.scope_id,))[0]
        cutoff = (last["cutoff"] or first) + WINDOW
        next_pin = cutoff
        replay_finished_at = None
        drain_timeout = config.get("batch", {}).get("drain_timeout_seconds")
        late_sent = False
        stable = None
        stopping = False
        next_progress = 0
        next_warmup_log = time.monotonic() + 20
        retention_cfg = config.get("retention", {})
        retention_interval = retention_cfg.get("interval_seconds", 3600 if not demo else 0)
        next_retention = time.monotonic() + retention_interval if retention_interval > 0 else float("inf")
        all_worker_names = sorted([*invocations, "replay"])
        while True:
            for name, worker in workers.items():
                if worker.poll() is None:
                    continue
                if name not in retry_at:
                    failures[name] = failures.get(name,0) + 1
                    if failures[name] > 4:
                        raise RuntimeError(f"{name} repeatedly exited with status {worker.returncode}")
                    retry_at[name] = time.monotonic() + 2 ** failures[name]
                    LOG.warning("%s exited with status %s; restarting from saved progress",name,worker.returncode)
                elif time.monotonic() >= retry_at[name]:
                    spawn(name)
                    del retry_at[name]
            if demo:
                if replay.done():
                    replay.result()
                ready = {name for name, worker in workers.items()
                         if worker.poll() is None and (ready_dir / str(worker.pid)).exists()}
                if frontier is not None or replay.done():
                    ready.add("replay")
                if ready != previous_ready:
                    state = clock.ready(ready)
                    previous_ready = ready
                    LOG.info("Simulation %s, ready %s/%s", state, len(ready), len(workers)+1)
                    next_warmup_log = time.monotonic() + 20
                    if state == "READY" and auto_start:
                        clock.command("start")
                        LOG.info("E2E started at %gx through %s", config["clock"]["speed"], until)
                    elif state == "READY":
                        LOG.info("Send POST /simulation/start to start replay")
                status = clock.status()
                if status["status"] not in ("RUNNING", "STOPPING"):
                    if status["status"] == "WARMING_UP" and time.monotonic() >= next_warmup_log:
                        waiting = [name for name in all_worker_names if name not in ready]
                        LOG.info("Simulation WARMING_UP, ready %s/%s, waiting for: %s",
                                 len(ready), len(workers)+1, ", ".join(waiting))
                        next_warmup_log = time.monotonic() + 20
                    time.sleep(0.2)
                    continue
                now = datetime.fromisoformat(status["now"])
                if fixture and fixture.name == "case-05" and now >= start + WINDOW * 4:
                    from scripts.fixture_evidence import observe_serving
                    observe_serving(directory, analytical, now)
                if auto_start and time.monotonic() >= next_progress:
                    phase = "Draining" if now >= until else f"Replaying {fixture.name if fixture else 'TLC'}"
                    expected = max(0, (until - first) // WINDOW)
                    published = expected - pending_windows(analytical, first, until)
                    LOG.info("%s | clock %s | Batch %d/%d", phase, now, published, expected)
                    next_progress = time.monotonic() + 20
                if status["status"] == "STOPPING" and not stopping:
                    stop.set()
                    stopping = True
                    # Do not invent confirmed coverage for a partial last window.
                    # If the source is behind, only buckets it crossed after Kafka ACKs are complete.
                    through = now if operational.get("run", "replay_done") else min(now, frontier or start)
                    complete = floor_window(through)
                    until = min(until, complete) if until else complete
                replay_ready = replay.done() or (not stopping and frontier is not None and frontier >= cutoff)
            else:
                now = datetime.now(timezone.utc)
                replay_ready = True
            if separate_reconciliation:
                if demo and replay.done() and until and now >= until:
                    if replay_finished_at is None:
                        recorded = analytical.get("run", "batch_replay_finished")
                        replay_finished_at = (datetime.fromisoformat(recorded["at"]) if recorded
                                              else datetime.now(timezone.utc))
                        analytical.put("run", [("batch_replay_finished", {"at": replay_finished_at.isoformat()},
                                                  None, None)])
                    if drain_timeout and (datetime.now(timezone.utc) - replay_finished_at).total_seconds() > drain_timeout:
                        failures["draining_timeout"] = True
                        write_summary(directory, operational, analytical, clock, failures, time.monotonic()-started,
                                      batch_v3=True)
                        return 1
                    with transaction(analytical.dsn) as conn:
                        failed_batches = rows(conn, """
                            SELECT cutoff,error FROM batch_cutoff_work WHERE scope_id=%s AND status='failed'
                            ORDER BY cutoff
                        """, (analytical.scope_id,))
                    if failed_batches:
                        failures["batch_failed_cutoffs"] = failed_batches
                        write_summary(directory, operational, analytical, clock, failures, time.monotonic()-started,
                                      batch_v3=True)
                        return 1
                pin_through = now if not demo or replay.done() else min(now, frontier or first)
                if until:
                    pin_through = min(pin_through, until)
                while next_pin <= pin_through:
                    key = next_pin.isoformat()
                    if operational.get("parallel_pin", key) is None:
                        pin = raw_ranges(consumer, parts, launch["beginnings"])
                        operational.put("parallel_pin", [(key, pin, next_pin, None)])
                        analytical.put("batch_window_observed", [(
                            key, {"observed_at": datetime.now(timezone.utc).isoformat()}, next_pin, None,
                        )])
                    if next_pin > cutoff:
                        analytical.put("batch_snapshot_pending", [(
                            key, {"reason": "PREVIOUS_SNAPSHOT_PENDING"}, next_pin, None,
                        )])
                    next_pin += WINDOW
            stream_ready = not separate_reconciliation or publish_ready_stream_windows(operational, analytical, zones)
            if until and cutoff > until:
                if separate_reconciliation and demo and not stream_ready and now >= until and replay.done():
                    final_ranges = raw_ranges(consumer, parts, launch["beginnings"])
                    if drained(operational, analytical, final_ranges, config["admission_policy_version"], now,
                               wait_for_q2="q2" in workers):
                        stream_ready = publish_ready_stream_windows(operational, analytical, zones, end_of_replay=True)
                if now >= until and stream_ready and not pending_windows(analytical, first, until):
                    if demo:
                        spans = raw_ranges(consumer, parts, launch["beginnings"])
                        if stable != spans or not drained(
                            operational, analytical, spans, config["admission_policy_version"], now,
                            wait_for_q2="q2" in workers,
                        ):
                            stable = spans
                            time.sleep(1)
                            continue
                        from nyc_taxi_pipeline.pipeline.stream.spike_finalizer import spikes_drained
                        if not spikes_drained(analytical, start, now):
                            time.sleep(1)
                            continue
                        if fixture and not late_sent and (fixture / "late_after_final.jsonl").exists():
                            from scripts.run_mvp import _publish_fixture_replay, TaxiPublisher
                            with TaxiPublisher.from_config(config) as publisher:
                                n = _publish_fixture_replay(fixture, config, operational, publisher, clock, stop,
                                                            until=until, filename="late_after_final.jsonl")
                            operational.put("run", [("late_sent", {"count": n}, None, None)])
                            late_sent = True
                            stable = None
                            continue
                        if separate_reconciliation:
                            correction = enqueue_final_correction(config, operational, analytical, first, until, spans)
                            if correction["status"] == "failed":
                                raise RuntimeError(f"Final Batch correction failed: {correction.get('error')}")
                            if correction["status"] != "published":
                                time.sleep(1)
                                continue
                            with transaction(analytical.dsn) as conn:
                                daily_pending = rows(conn, """
                                    SELECT 1 FROM batch_daily_work WHERE scope_id=%s AND
                                      (refreshed_at IS NULL OR refreshed_at<requested_at) LIMIT 1
                                """, (analytical.scope_id,))
                            if daily_pending:
                                time.sleep(1)
                                continue
                        clock.finish()
                    write_summary(directory, operational, analytical, clock, failures, time.monotonic()-started,
                                  batch_v3=separate_reconciliation)
                    if demo:
                        from nyc_taxi_pipeline.pipeline.stream.spike_measurement import (
                            collect_spike_measurements, measurement_enabled,
                        )
                        if measurement_enabled(config):
                            try:
                                measurement = collect_spike_measurements(analytical, config)
                                if measurement is not None:
                                    (directory / "spike_measurement.json").write_text(
                                        json.dumps(measurement, indent=2) + "\n", encoding="utf8",
                                    )
                            except Exception:
                                LOG.warning("Spike measurement unavailable", exc_info=True)
                    if fixture:
                        from scripts.fixture_evidence import collect
                        collect(directory, operational, analytical, config)
                    if auto_start:
                        LOG.info("Finished. Run docker compose run --rm report --replay-id %s", operational.replay_id)
                    return 0
            elif now >= cutoff and replay_ready:
                key = cutoff.isoformat()
                pin = operational.get("parallel_pin",key)
                if pin is None:
                    pin = raw_ranges(consumer, parts, launch["beginnings"])
                    operational.put("parallel_pin",[(key,pin,None,None)],replace=True)
                state = seal(config,operational,analytical,first,cutoff,pin,zones,
                             wait_for_stream=not separate_reconciliation)
                if state is not None:
                    if state:
                        LOG.info("%s %s", "Committed Batch snapshot for cutoff" if separate_reconciliation
                                 else "Published Q1 cutoff", cutoff)
                        cutoff += WINDOW
                        if stream_ready and time.monotonic() >= next_retention:
                            from datetime import timedelta
                            from nyc_taxi_pipeline.warehouse.retention import cleanup_olap_state, cleanup_operational_data

                            age_sec = int(retention_cfg.get("min_trip_age_seconds", 3600))
                            try:
                                cleanup_operational_data(
                                    operational.dsn,
                                    scope_id=operational.scope_id,
                                    replay_id=operational.replay_id,
                                    cutoff=cutoff - WINDOW,
                                    min_trip_age_seconds=age_sec,
                                    analytics_dsn=analytical.dsn,
                                )
                                cleanup_olap_state(
                                    analytical.dsn,
                                    scope_id=analytical.scope_id,
                                    replay_id=analytical.replay_id,
                                    retain_before=(cutoff - WINDOW) - timedelta(seconds=max(age_sec, 7200)),
                                )
                            except Exception:
                                LOG.warning("Periodic retention run failed; will retry next interval", exc_info=True)
                            next_retention = time.monotonic() + retention_interval
                    else:
                        # Include already accepted events before sealing Admission.
                        previous = tuple((r["partition"],r["offset_end"]) for r in pin)
                        operational.put("parallel_pin_history",[((key,previous),pin,None,None)])
                        extended = raw_ranges(consumer, parts, launch["beginnings"])
                        operational.put("parallel_pin",[(key,extended,None,None)],replace=True)
            time.sleep((0.5 if replay_ready else 0.1) if demo else 2)
