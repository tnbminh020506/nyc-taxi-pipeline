"""Run independent operational intake, Q2, transactional outbox or demo workers."""
import argparse
import json
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.customer_simulator import CustomerPolicy, customer_page
from nyc_taxi_pipeline.ingestion.dropoff_simulator import publish_dropoff
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
from nyc_taxi_pipeline.pipeline.stream import h3_matching
from nyc_taxi_pipeline.shared.clock import worker_active, worker_ready
from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, json_value, rows
from nyc_taxi_pipeline.warehouse.schedule_repository import ScheduleRepository


def emit_state(store, producer, topic, limit):
    with transaction(store.dsn) as conn:
        records = rows(conn, """SELECT sequence,message_key,payload FROM dispatch_state_outbox
            WHERE scope_id=%s ORDER BY sequence LIMIT %s FOR UPDATE SKIP LOCKED""", (store.scope_id,limit))
        futures = [producer.send(topic, key=record["message_key"].encode(),
                                 value=json.dumps(record["payload"]).encode()) for record in records]
        for future in futures:
            future.get(timeout=30)
        if records:
            execute(conn,"DELETE FROM dispatch_state_outbox WHERE sequence=ANY(%s)", ([r["sequence"] for r in records],))
        return len(records)


def save_schedule(conn, store, record, pickup):
    # Read the plan written in the dispatch transaction. The raw Kafka record
    # proves this particular pickup was actually produced (including ack loss).
    committed = rows(conn, """UPDATE pickup_outbox SET status='acked',acked_at=coalesce(acked_at,now()),
        kafka_topic=%s,kafka_partition=%s,kafka_offset=%s WHERE scope_id=%s AND replay_id=%s AND event_id=%s
        AND trip_id=%s AND outbox_id=%s AND payload->'request_ids'=%s RETURNING payload""",
        (record.topic,record.partition,record.offset,store.scope_id,store.replay_id,pickup["event_id"],
         pickup["trip_id"],pickup["outbox_id"],json_value(pickup["request_ids"])))
    for row in committed:
        for member in row["payload"].get("demo_plan", []):
            event = member["event"]
            execute(conn, """INSERT INTO scheduled_events(scheduled_event_id,event_id,replay_id,scope_id,
                trip_id,request_id,trip_started_at,due_at,source_duration_seconds,payload,status)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'pending') ON CONFLICT DO NOTHING""",
                (event["scheduled_event_id"],event["event_id"],store.replay_id,store.scope_id,pickup["trip_id"],
                 event["request_id"],row["payload"]["picked_up_at"],event["completed_at"],member["duration"],json_value(event)))


def intake(repository, event, wait):
    from nyc_taxi_pipeline.pipeline.stream.ride_matching import REQUEST_FIELDS
    kind = event["event_type"]
    if kind == "ride_requested":
        fields = {name:event.get(name) for name in REQUEST_FIELDS}
        for name in ("consent_reference", "source_record_id", "source_file"):
            fields[name] = event.get(name)
        repository.register_requests([fields],wait)
    elif kind == "pickup_completed":
        repository.record_pickup(event["replay_id"],event["trip_id"],event["request_ids"],event["picked_up_at"],
                                 dropoff_ordered=event.get("dropoff_ordered"))
    elif kind == "dropoff_completed":
        repository.record_dropoff(event["replay_id"],event["trip_id"],event["request_id"],event["completed_at"],
                                  zone=event["dropoff_zone_id"],event_id=event["event_id"])


def wait_for_run(consumer, active, pending):
    """Keep group membership during a pause. Preserve any records from assignment/rebalance."""
    while not active():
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


def main(argv=None):
    from kafka import KafkaConsumer
    from requests import Session
    from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role",required=True,choices=("intake","q2","outbox","pickup","dropoff","customer"))
    parser.add_argument("--config",required=True,type=Path)
    parser.add_argument("--once",action="store_true")
    args = parser.parse_args(argv)
    config = load_config(args.config)
    store = ReplayStateStore.from_config(config)
    role = args.role
    kafka = config["kafka"]
    state = kafka.get("state_topic","taxi.dispatch.v1")
    accepted = kafka.get("accepted_topic","taxi.accepted.v1")
    raw = kafka.get("topic","taxi-events")
    topics = {"intake":[accepted],"q2":[accepted,state],"pickup":[state],"dropoff":[raw]}
    limit = int(config.get("dispatch",{}).get("batch_size",500))
    if not 1 <= limit <= 10000:
        raise ValueError("dispatch.batch_size must be in 1..10000")
    live = config.get("mode") == "live"
    if live and role in ("pickup","dropoff","customer"):
        raise ValueError("Demo workers require replay mode")
    sim_clock = None if live else store.replay_clock(config)
    now = (lambda: datetime.now(timezone.utc)) if live else sim_clock.now
    def active():
        return worker_active(sim_clock)

    from types import SimpleNamespace
    clock = SimpleNamespace(now=now)
    wait = timedelta(seconds=config["hyperparameters"]["initial_wait_seconds"])
    priority = config["hyperparameters"].get("solo_priority_window_seconds", 1)
    repository = DispatchRepository(store, target=True, solo_priority_window_seconds=priority)
    schedule = ScheduleRepository(store.dsn, scope_id=store.scope_id)
    api = config.get("api",{})
    api_url = api.get("url",f"http://127.0.0.1:{api.get('port',8080)}")
    with ExitStack() as stack:
        session = stack.enter_context(Session())
        publisher = stack.enter_context(TaxiPublisher.from_config(config)) if role in ("outbox","pickup","dropoff") else None
        consumer, pending = None, {}
        if role == "customer":
            policy = CustomerPolicy(**config.get("customer_simulator", {}))
            pool = stack.enter_context(ThreadPoolExecutor(max_workers=policy.workers))
            cursor = ""
        if role in topics:
            consumer = KafkaConsumer(*topics[role],bootstrap_servers=kafka["bootstrap_servers"],
                group_id=f"taxi.{role}.v1.{store.scope_id}.{store.replay_id}",enable_auto_commit=False,
                auto_offset_reset="earliest",isolation_level="read_committed",max_poll_records=limit)
            stack.callback(consumer.close)
            while not consumer.assignment() and not pending:
                pending = consumer.poll(timeout_ms=100)
        worker_ready()
        next_expiry_check = 0
        reported = time.monotonic()
        consumed = 0
        # Check the solo grace period on the business clock, including accelerated demo runs.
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
                cursor, decisions = customer_page(store, api_url, policy, pool, now(), active, cursor, limit)
                consumed += decisions
                if not cursor and not args.once:
                    time.sleep(0.05)
            elif role == "outbox":
                emitted = emit_state(store,publisher.producer,state,limit)
                consumed += emitted
                if not emitted and not args.once:
                    time.sleep(0.1)
            else:
                batches = pending or consumer.poll(timeout_ms=tick_ms if role == "intake" else 100,max_records=limit)
                pending = {}
                for records in batches.values():
                    for record in records:
                        try:
                            event = json.loads(record.value)
                        except (ValueError, UnicodeError, TypeError):
                            if role == "dropoff":
                                continue  # Raw malformed events are owned by Admission/Archive.
                            raise
                        if (not isinstance(event,dict) or event.get("scope_id") != store.scope_id
                                or event.get("replay_id") != store.replay_id):
                            continue
                        if role == "intake":
                            intake(repository,event,wait)
                        elif role == "q2":
                            if record.topic == accepted and event.get("event_type") == "ride_requested":
                                event = dict(event,status="waiting",version=0,
                                    expires_at=datetime.fromisoformat(event["requested_at"]) + wait)
                            elif event.get("type") != "request_state":
                                continue
                            with transaction(store.dsn) as conn:
                                h3_matching.apply_state(conn,event)
                        elif role == "pickup" and event.get("type") == "dispatch_committed":
                            pickup = dict(event["pickup"])
                            pickup.pop("demo_plan",None)
                            publisher.publish(pickup)
                        elif role == "dropoff" and event.get("event_type") == "pickup_completed" and event.get("source_kind") == "dispatch" and all(event.get(k) for k in ("event_id","trip_id","outbox_id","request_ids")):
                            with transaction(store.dsn) as conn:
                                save_schedule(conn,store,record,event)
                if batches:
                    consumer.commit()
                    consumed += sum(map(len, batches.values()))
                if role == "q2":
                    for _ in range(limit):
                        if not active() or not h3_matching.propose_one(store,api_url,now(),session):
                            break
                elif role == "dropoff":
                    for _ in range(limit):
                        if not active() or not publish_dropoff(schedule,publisher,clock):
                            break
            elapsed = time.monotonic() - reported
            if elapsed >= 10:
                sample = {"at": datetime.now(timezone.utc).isoformat(), "role": role}
                if consumer is not None:
                    ends = consumer.end_offsets(consumer.assignment())
                    sample["lag"] = sum(max(0, end - consumer.position(tp)) for tp, end in ends.items())
                elif role == "outbox":
                    with transaction(store.dsn) as conn:
                        sample["pending"] = rows(conn, "SELECT count(*) AS n FROM dispatch_state_outbox WHERE scope_id=%s",
                                                 (store.scope_id,))[0]["n"]
                sample["decisions_per_second" if role == "customer" else "records_per_second"] = consumed / elapsed
                print(json.dumps(sample), flush=True)
                reported, consumed = time.monotonic(), 0
            if args.once:
                break


if __name__ == "__main__":
    main()
