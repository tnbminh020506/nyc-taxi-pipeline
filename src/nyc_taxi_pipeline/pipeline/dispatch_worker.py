"""Run independent operational intake, In-Memory H3 Q2, Batch Outbox or In-Memory Dropoff workers."""
import argparse
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.customer_simulator import CustomerPolicy, customer_page
from nyc_taxi_pipeline.ingestion.dropoff_simulator.wheel import InMemoryDropoffWheel
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
from nyc_taxi_pipeline.pipeline.stream.h3_matching import InMemoryH3Matcher
from nyc_taxi_pipeline.shared.clock import clock_frozen, worker_active, worker_ready
from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, rows


Q2_BUSY_POLL_MS = 10
Q2_TURN_SECONDS = 1.0
Q2_ANCHORS_PER_POLL = 4
Q2_PROPOSALS_PER_ANCHOR = 4
Q2_DRAIN_SECONDS = 10.0


def q2_drain_status(store, status, frozen, *, seconds, now):
    """Persist the cutoff deadline across worker restarts and report unfinished requests."""
    if not frozen or (status and status["finished"]):
        return status
    if status is None:
        status = {"deadline": now + seconds, "finished": False}
    elif now < status["deadline"]:
        return status
    else:
        with transaction(store.dsn) as conn:
            remaining = rows(conn, """
                SELECT count(*) AS total FROM ride_requests
                WHERE replay_id = %s AND (status = 'reserved'
                    OR (status = 'waiting' AND match_eligible))
            """, (store.replay_id,))[0]["total"]
        status = {**status, "finished": True, "remaining_requests": remaining}
    store.put("worker_status", [("q2_drain", status, None, None)], replace=True)
    if status["finished"]:
        print(json.dumps({"role": "q2", "drain": status}), flush=True)
    return status


def customer_matching_open(clock, drain):
    """Let consent handling share the bounded Q2 window after the clock freezes."""
    return worker_active(clock) and (
        not clock_frozen(clock)
        or (drain is not None and not drain["finished"] and time.time() < drain["deadline"])
    )


def emit_state(store, producer, topic, limit):
    """Batch-relay OLTP state/dispatch outbox rows to Kafka (<= 100ms idle poll, 0 single-row claim)."""
    with transaction(store.dsn) as conn:
        records = rows(
            conn,
            """SELECT sequence, message_key, payload FROM dispatch_state_outbox
               WHERE scope_id = %s ORDER BY sequence LIMIT %s FOR UPDATE SKIP LOCKED""",
            (store.scope_id, limit),
        )
        futures = [
            producer.send(
                topic,
                key=record["message_key"].encode(),
                value=json.dumps(record["payload"]).encode(),
            )
            for record in records
        ]
        for future in futures:
            future.get(timeout=30)
        if records:
            execute(
                conn,
                "DELETE FROM dispatch_state_outbox WHERE sequence = ANY(%s)",
                ([r["sequence"] for r in records],),
            )
        return len(records)


def intake(repository, event, wait):
    """Apply accepted ride lifecycle events into Kho 3A OLTP (Single-Writer domain mutation)."""
    from nyc_taxi_pipeline.pipeline.stream.ride_matching import REQUEST_FIELDS

    kind = event["event_type"]
    if kind == "ride_requested":
        fields = {name: event.get(name) for name in REQUEST_FIELDS}
        for name in ("consent_reference", "source_record_id", "source_file"):
            fields[name] = event.get(name)
        repository.register_requests([fields], wait)
    elif kind == "pickup_completed":
        repository.record_pickup(
            event["replay_id"],
            event["trip_id"],
            event["request_ids"],
            event["picked_up_at"],
            dropoff_ordered=event.get("dropoff_ordered"),
        )
        # Mark pickup_outbox acked once Kafka pickup_completed has flowed through Admission.
        if event.get("outbox_id"):
            with transaction(repository.store.dsn) as conn:
                execute(
                    conn,
                    """UPDATE pickup_outbox
                       SET status = 'acked', acked_at = coalesce(acked_at, now()),
                           kafka_topic = coalesce(kafka_topic, %s),
                           kafka_partition = coalesce(kafka_partition, %s),
                           kafka_offset = coalesce(kafka_offset, %s)
                       WHERE scope_id = %s AND replay_id = %s AND outbox_id = %s""",
                    (
                        event.get("raw_topic"),
                        event.get("raw_partition"),
                        event.get("raw_offset"),
                        repository.store.scope_id,
                        repository.store.replay_id,
                        event["outbox_id"],
                    ),
                )
    elif kind == "dropoff_completed":
        repository.record_dropoff(
            event["replay_id"],
            event["trip_id"],
            event["request_id"],
            event["completed_at"],
            zone=event["dropoff_zone_id"],
            event_id=event["event_id"],
        )


def intake_batch(repository, events, wait):
    """Apply a batch of accepted ride lifecycle events into Kho 3A OLTP (batched ride_requested writes)."""
    from nyc_taxi_pipeline.pipeline.stream.ride_matching import REQUEST_FIELDS

    pending_requests = []

    def flush_requests():
        if pending_requests:
            repository.register_requests(pending_requests, wait)
            pending_requests.clear()

    for event in events:
        kind = event.get("event_type")
        if kind == "ride_requested":
            fields = {name: event.get(name) for name in REQUEST_FIELDS}
            for name in ("consent_reference", "source_record_id", "source_file"):
                fields[name] = event.get(name)
            pending_requests.append(fields)
        else:
            flush_requests()
            intake(repository, event, wait)
    flush_requests()


def wait_for_run(consumer, active, pending, stop_event=None):
    """Keep group membership during a pause. Preserve any records from assignment/rebalance."""
    while not active():
        if stop_event is not None and stop_event.is_set():
            return
        if consumer is None:
            time.sleep(0.1)
            continue
        assigned = consumer.assignment()
        if assigned:
            consumer.pause(*assigned)
        for partition, records in consumer.poll(timeout_ms=100).items():
            pending.setdefault(partition, []).extend(records)
    if consumer is not None and consumer.paused():
        consumer.resume(*consumer.paused())


def run_intake_loop(
    config,
    store,
    repository,
    clock,
    stop_event,
    *,
    limit=500,
    ready_event=None,
    on_fatal=None,
):
    """Background Single-Writer intake consumer embedded inside the Dispatch Service."""
    from kafka import KafkaConsumer

    log = logging.getLogger("single_writer_intake")
    kafka = config["kafka"]
    accepted = kafka.get("accepted_topic", "taxi.accepted.v1")
    wait = timedelta(seconds=config["hyperparameters"]["initial_wait_seconds"])
    live = config.get("mode") == "live"
    sim_clock = None if live else clock
    now = (lambda: datetime.now(timezone.utc)) if live else clock.now

    def active():
        return not stop_event.is_set() and worker_active(sim_clock)

    consumer = None
    consecutive_errors = 0
    max_consecutive_errors = 5
    try:
        consumer = KafkaConsumer(
            accepted,
            bootstrap_servers=kafka["bootstrap_servers"],
            group_id=f"taxi.intake.v1.{store.scope_id}.{store.replay_id}",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            isolation_level="read_committed",
            max_poll_records=limit,
        )
        pending = {}
        while not stop_event.is_set() and not consumer.assignment() and not pending:
            pending = consumer.poll(timeout_ms=100)
        if ready_event is not None:
            ready_event.set()
        next_expiry_check = 0.0
        tick_ms = 100
        while not stop_event.is_set():
            try:
                wait_for_run(consumer, active, pending, stop_event=stop_event)
                if stop_event.is_set():
                    break
                if time.monotonic() >= next_expiry_check:
                    instant = now()
                    if sim_clock is not None:
                        speed = sim_clock.speed if hasattr(sim_clock, "speed") else sim_clock.state()["speed"]
                        tick_ms = max(10, int(100 / max(speed, 1)))
                    repository.finalize_ready(store.replay_id, instant)
                    repository.expire_requests(store.replay_id, instant)
                    next_expiry_check = time.monotonic() + tick_ms / 1000
                batches = pending or consumer.poll(timeout_ms=tick_ms, max_records=limit)
                if batches:
                    pending = batches
                batch_events = []
                for records in batches.values():
                    for record in records:
                        try:
                            event = json.loads(record.value)
                        except (ValueError, UnicodeError, TypeError):
                            log.warning("Skipping malformed JSON on %s offset %s", record.topic, record.offset)
                            continue
                        if (
                            not isinstance(event, dict)
                            or event.get("scope_id") != store.scope_id
                            or event.get("replay_id") != store.replay_id
                        ):
                            continue
                        batch_events.append(event)
                if batch_events:
                    intake_batch(repository, batch_events, wait)
                if batches:
                    consumer.commit()
                pending = {}
                consecutive_errors = 0
            except Exception as exc:
                consecutive_errors += 1
                log.exception(
                    "Embedded intake error (%d/%d): %s", consecutive_errors, max_consecutive_errors, exc
                )
                if consecutive_errors >= max_consecutive_errors:
                    if on_fatal is not None:
                        on_fatal(exc)
                    raise
                time.sleep(min(2 ** consecutive_errors, 5))
    except Exception as exc:
        if ready_event is not None:
            ready_event.set()
        if on_fatal is not None and consecutive_errors < max_consecutive_errors:
            on_fatal(exc)
        raise
    finally:
        if consumer is not None:
            consumer.close()


def main(argv=None):
    from kafka import KafkaConsumer
    from requests import Session
    from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role", required=True, choices=("intake", "q2", "outbox", "pickup", "dropoff", "customer"))
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)
    config = load_config(args.config)
    store = ReplayStateStore.from_config(config)
    role = args.role
    kafka = config["kafka"]
    state = kafka.get("state_topic", "taxi.dispatch.v1")
    accepted = kafka.get("accepted_topic", "taxi.accepted.v1")
    raw = kafka.get("topic", "taxi-events")
    # Dropoff timing wheel subscribes purely to Kafka (state + raw) -> 0 DB poll!
    topics = {"intake": [accepted], "q2": [state], "pickup": [state], "dropoff": [state, raw]}
    limit = int(config.get("dispatch", {}).get("batch_size", 500))
    if not 1 <= limit <= 10000:
        raise ValueError("dispatch.batch_size must be in 1..10000")
    live = config.get("mode") == "live"
    if live and role in ("pickup", "dropoff", "customer"):
        raise ValueError("Demo workers require replay mode")
    sim_clock = None if live else store.replay_clock(config)
    now = (lambda: datetime.now(timezone.utc)) if live else sim_clock.now

    def active():
        return worker_active(sim_clock)

    wait = timedelta(seconds=config["hyperparameters"]["initial_wait_seconds"])
    priority = config["hyperparameters"].get("solo_priority_window_seconds", 1)
    repository = DispatchRepository(store, target=True, solo_priority_window_seconds=priority)
    api = config.get("api", {})
    api_url = api.get("url", f"http://127.0.0.1:{api.get('port', 8080)}")

    # In-memory engines for Q2 (H3 RAM) and Dropoff (Timing Wheel RAM)
    matcher = InMemoryH3Matcher(store.scope_id, store.replay_id) if role == "q2" else None
    wheel = InMemoryDropoffWheel() if role == "dropoff" else None
    if matcher is not None:
        matcher.warmup_from_store(store)
    q2_drain = store.get("worker_status", "q2_drain") if matcher is not None else None
    q2_drain_seconds = float(api.get("q2_drain_seconds", Q2_DRAIN_SECONDS))

    with ExitStack() as stack:
        session = stack.enter_context(Session())
        publisher = stack.enter_context(TaxiPublisher.from_config(config)) if role in ("outbox", "pickup", "dropoff") else None
        consumer, pending = None, {}
        if role == "customer":
            policy = CustomerPolicy(**config.get("customer_simulator", {}))
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=policy.workers))
            cursor = ""
        if role in topics:
            # Dropoff rebuilds RAM wheel from earliest Kafka messages on restart (0 DB state).
            group = (
                f"taxi.dropoff.v1.{store.scope_id}.{store.replay_id}.{uuid4().hex[:8]}"
                if role == "dropoff"
                else f"taxi.{role}.v1.{store.scope_id}.{store.replay_id}"
            )
            consumer = KafkaConsumer(
                *topics[role],
                bootstrap_servers=kafka["bootstrap_servers"],
                group_id=group,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                isolation_level="read_committed",
                max_poll_records=limit,
            )
            stack.callback(consumer.close)
            while not consumer.assignment() and not pending:
                pending = consumer.poll(timeout_ms=100)
        worker_ready()
        next_expiry_check = 0
        reported = time.monotonic()
        consumed = 0
        q2_progress = False
        tick_ms = 100
        while True:
            wait_for_run(consumer, active, pending)
            if role == "intake" and time.monotonic() >= next_expiry_check:
                instant = now()
                if sim_clock is not None:
                    speed = sim_clock.speed if hasattr(sim_clock, "speed") else sim_clock.state()["speed"]
                    tick_ms = max(10, int(100 / max(speed, 1)))
                repository.finalize_ready(store.replay_id, instant)
                repository.expire_requests(store.replay_id, instant)
                next_expiry_check = time.monotonic() + tick_ms / 1000
            if role == "customer":
                if q2_drain is None and clock_frozen(sim_clock):
                    q2_drain = store.get("worker_status", "q2_drain")
                if not customer_matching_open(sim_clock, q2_drain):
                    if not args.once:
                        time.sleep(0.1)
                else:
                    cursor, decisions = customer_page(
                        store,
                        api_url,
                        policy,
                        pool,
                        now(),
                        lambda: customer_matching_open(sim_clock, q2_drain),
                        cursor,
                        limit,
                    )
                    consumed += decisions
                    if not cursor and not args.once:
                        time.sleep(0.05)
            elif role == "outbox":
                emitted = emit_state(store, publisher.producer, state, limit)
                consumed += emitted
                if not emitted and not args.once:
                    time.sleep(0.1)
            else:
                poll_ms = tick_ms if role == "intake" else 100
                if role == "q2" and q2_progress and matcher.pending_count:
                    poll_ms = Q2_BUSY_POLL_MS
                batches = pending or consumer.poll(timeout_ms=poll_ms, max_records=limit)
                pending = {}
                q2_events = []
                intake_events = []
                for records in batches.values():
                    for record in records:
                        try:
                            event = json.loads(record.value)
                        except (ValueError, UnicodeError, TypeError):
                            if role == "dropoff":
                                continue
                            raise
                        if (
                            not isinstance(event, dict)
                            or event.get("scope_id") != store.scope_id
                            or event.get("replay_id") != store.replay_id
                        ):
                            continue
                        if role == "intake":
                            intake_events.append(event)
                        elif role == "q2":
                            if event.get("type") in ("request_state", "pair_rejected"):
                                q2_events.append(event)
                        elif role == "pickup" and event.get("type") == "dispatch_committed":
                            pickup = dict(event["pickup"])
                            pickup.pop("demo_plan", None)
                            publisher.publish(pickup)
                        elif role == "dropoff":
                            if event.get("type") == "dispatch_committed" and isinstance(event.get("pickup"), dict):
                                wheel.register_committed(event["pickup"])
                            elif (
                                event.get("event_type") == "pickup_completed"
                                and event.get("source_kind") == "dispatch"
                                and all(event.get(k) for k in ("event_id", "trip_id", "outbox_id", "request_ids"))
                            ):
                                wheel.confirm_pickup(event)
                            elif event.get("event_type") == "dropoff_completed" and event.get("event_id"):
                                wheel.mark_emitted(event["event_id"])
                if intake_events:
                    intake_batch(repository, intake_events, wait)
                if q2_events:
                    matcher.apply_states(q2_events, enqueue=not (q2_drain and q2_drain["finished"]))
                if batches:
                    if consumer.config.get("group_id"):
                        consumer.commit()
                    consumed += sum(map(len, batches.values()))
                if role == "q2":
                    q2_progress = False
                    wall_now = time.time()
                    q2_drain = q2_drain_status(
                        store, q2_drain, clock_frozen(sim_clock),
                        seconds=q2_drain_seconds, now=wall_now,
                    )
                    if not (q2_drain and q2_drain["finished"]):
                        budget = Q2_TURN_SECONDS
                        if q2_drain:
                            budget = min(budget, q2_drain["deadline"] - wall_now)
                        deadline = time.monotonic() + budget
                        for _ in range(min(limit, Q2_ANCHORS_PER_POLL)):
                            if not active() or not matcher.propose_one(
                                api_url, now(), session, deadline=deadline,
                                max_proposals=Q2_PROPOSALS_PER_ANCHOR,
                            ):
                                break
                            q2_progress = True
                elif role == "dropoff":
                    if active():
                        instant = now()
                        consumed += wheel.emit_due(instant, publisher, limit=limit)
                        due_left = wheel.due_count(instant)
                        if due_left != getattr(wheel, "_last_reported_due", None):
                            store.put("worker_status", [("dropoff", {"due_pending": due_left}, None, None)], replace=True)
                            wheel._last_reported_due = due_left
            elapsed = time.monotonic() - reported
            if elapsed >= 10:
                sample = {"at": datetime.now(timezone.utc).isoformat(), "role": role}
                if consumer is not None and consumer.assignment():
                    ends = consumer.end_offsets(consumer.assignment())
                    sample["lag"] = sum(max(0, end - consumer.position(tp)) for tp, end in ends.items())
                elif role == "outbox":
                    with transaction(store.dsn) as conn:
                        sample["pending"] = rows(
                            conn,
                            "SELECT count(*) AS n FROM dispatch_state_outbox WHERE scope_id = %s",
                            (store.scope_id,),
                        )[0]["n"]
                if matcher is not None:
                    sample["active_h3_requests"] = matcher.active_count
                    sample["pending_h3_queue"] = matcher.pending_count
                if wheel is not None:
                    sample["pending_wheel_dropoffs"] = wheel.pending_count
                sample["decisions_per_second" if role == "customer" else "records_per_second"] = consumed / elapsed
                print(json.dumps(sample), flush=True)
                reported, consumed = time.monotonic(), 0
            if args.once:
                break


if __name__ == "__main__":
    main()
