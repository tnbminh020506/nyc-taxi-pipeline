"""Exercise the independent Q1 writers and their cutoff against real PostgreSQL."""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.parallel_cutoff import freeze_projection, writers_ready
from nyc_taxi_pipeline.pipeline.stream import q1_worker as q1
from nyc_taxi_pipeline.warehouse.connection import read_sql, transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, rows


def main():
    config = load_config(Path("configs/parallel.example.yaml"))
    scope = "verify-" + uuid4().hex
    config["replay"] = {"scope_id":scope,"replay_id":scope}
    ops = ReplayStateStore.from_config(config)
    db = ReplayStateStore.from_config(config,role="olap")
    assert ops.dsn != db.dsn
    ops.initialize()
    db.initialize()
    with transaction(db.dsn) as conn:
        execute(conn,read_sql("q1.sql"))
    start = datetime(2025,1,20,13,tzinfo=timezone.utc)
    cutoff = start + timedelta(minutes=15)
    events = []
    def add(kind,minute,**fields):
        events.append(dict(scope_id=scope,replay_id=scope,event_type=kind,raw_topic="raw",raw_partition=0,
                           raw_offset=len(events),event_time=(start+timedelta(minutes=minute)).isoformat(),
                           pickup_zone_id=1,dropoff_zone_id=1,**fields))
    for r in "abcde":
        add("ride_requested",0,request_id=r)
    for members in ("ab","c","d","e"):
        for r in members:
            add("dropoff_completed",2,trip_id=members,request_id=r)
    add("dropoff_completed",2,trip_id="ab",request_id="outside")
    def stage(batch):
        q1.enqueue_partition([SimpleNamespace(value=json.dumps(e)) for e in batch],db.dsn,scope,scope,100)
    stage(events)
    q1.lifecycle_step(db,100)
    assert q1.prepare_alerts(db,config,100)
    def outage(_):
        raise TimeoutError("alert broker offline")
    try:
        q1.deliver_alerts(db,outage)
    except TimeoutError:
        pass
    for members in ("ab","c","d","e"):
        add("pickup_completed",1,trip_id=members,request_ids=list(members))
    stage(events)
    q1.lifecycle_step(db,100)
    with transaction(db.dsn) as conn:
        facts=rows(conn,"SELECT measure,count(*) n FROM q1_fact WHERE scope_id=%s GROUP BY measure",(scope,))
        assert {r["measure"]:r["n"] for r in facts} == dict(request_count=5,pickup_trip_count=4,
            completed_trip_count=4,dropoff_request_count=5,shared_trip_count=1)
        assert rows(conn,"SELECT status FROM q1_dropoff WHERE scope_id=%s AND request_id='outside'",(scope,))[0]["status"]=="wrong_member"
    for e in events:
        i=e["raw_offset"]
        ops.put("admission",[(("raw",0,i),dict(topic="raw",partition=0,offset=i,decision="accepted",policy_version="v1"),None,None)])
    with transaction(ops.dsn) as conn:
        execute(conn,"UPDATE mvp_state SET archived=true WHERE scope_id=%s",(scope,))
    spans=[dict(topic="raw",partition=0,offset_start=0,offset_end=len(events))]
    assert not writers_ready(ops,db,spans,"v1")
    while q1.prepare_alerts(db,config,100):
        q1.deliver_alerts(db,lambda _:None)
    assert writers_ready(ops,db,spans,"v1")
    with transaction(db.dsn) as conn:
        assert freeze_projection(conn,db,cutoff,dict(archive_offset_ranges=spans,input_snapshot_id="snap",
                                                       admission_policy_version="v1"),[1,2])
        totals = rows(conn, "SELECT global_counts FROM q1_publication WHERE scope_id=%s", (scope,))[0]
        assert totals["global_counts"]["completed_trip_count"] == 4  # Same-zone tie counts once.
        assert rows(conn,"SELECT count(*) n FROM q1_final_trip WHERE scope_id=%s",(scope,))[0]["n"] == 4
    from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
    from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository
    api = StreamRepository(db,PostgresBatchRepository(db,"history"))
    assert api.read_reconciliation(scope,start)["reconciliation_status"]=="pending"
    with transaction(db.dsn) as conn:
        execute(conn,"""INSERT INTO batch_runs(scope_id,replay_id,batch_version,input_snapshot_id,cutoff,
            archive_offset_ranges,admission_policy_version,coverage,publication_status,b1_status,b2_status,b3_status)
            VALUES (%s,%s,'v','snap',%s,%s::jsonb,'v1','{"status":"confirmed"}','published','staged','staged','staged')""",
            (scope,scope,cutoff,json.dumps(spans)))
    mismatch = api.read_reconciliation(scope,start)
    assert mismatch["reconciliation_status"]=="mismatch"
    assert mismatch["global"]["reconciliation_status"]=="pending"
    assert {r["reconciliation_reason"] for r in mismatch["rows"]}=={"missing_batch_row"}
    print("PASS: five metrics 5/4/5/4/1, early and invalid members, replay, S1 outage, both writer receipts")


if __name__=="__main__":
    main()
