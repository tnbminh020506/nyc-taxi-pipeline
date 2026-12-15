"""Run independent operational intake, Q2, transactional outbox or demo workers."""
import argparse
import json
import time
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.dropoff_simulator import publish_dropoff
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
from nyc_taxi_pipeline.pipeline.stream import h3_matching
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
        return bool(records)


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
        fields["consent_reference"] = event.get("consent_reference")
        repository.register_requests([fields],wait)
    elif kind == "pickup_completed":
        repository.record_pickup(event["replay_id"],event["trip_id"],event["request_ids"],event["picked_up_at"])
    elif kind == "dropoff_completed":
        repository.record_dropoff(event["replay_id"],event["trip_id"],event["request_id"],event["completed_at"],
                                  zone=event["dropoff_zone_id"],event_id=event["event_id"])


def main(argv=None):
    from kafka import KafkaConsumer
    from requests import Session
    from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role",required=True,choices=("intake","q2","outbox","pickup","dropoff"))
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
    if live and role in ("pickup","dropoff"):
        raise ValueError("Demo workers require replay mode")
    now = (lambda: datetime.now(timezone.utc)) if live else store.replay_clock(config).now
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
        if role in topics:
            consumer = KafkaConsumer(*topics[role],bootstrap_servers=kafka["bootstrap_servers"],
                group_id=f"taxi.{role}.v1.{store.scope_id}.{store.replay_id}",enable_auto_commit=False,
                auto_offset_reset="earliest",isolation_level="read_committed",max_poll_records=limit)
            stack.callback(consumer.close)
        next_expiry_check = 0
        while True:
            if role == "intake" and time.monotonic() >= next_expiry_check:
                instant = now()
                repository.finalize_ready(store.replay_id, instant)
                repository.expire_requests(store.replay_id, instant)
                next_expiry_check = time.monotonic() + 0.1
            if role == "outbox":
                if not emit_state(store,publisher.producer,state,limit) and not args.once:
                    time.sleep(0.1)
            else:
                batches = consumer.poll(timeout_ms=100,max_records=limit)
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
                if role == "q2":
                    for _ in range(limit):
                        if not h3_matching.propose_one(store,api_url,now(),session):
                            break
                elif role == "dropoff":
                    for _ in range(limit):
                        if not publish_dropoff(schedule,publisher,clock):
                            break
            if args.once:
                break


if __name__ == "__main__":
    main()
