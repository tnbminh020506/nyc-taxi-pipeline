"""Run the target entrypoints over Kafka, HDFS, PostgreSQL and Spark using a bounded fixture."""
import json
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import yaml
from kafka import KafkaProducer

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.kafka_publisher import prepare_topics
from nyc_taxi_pipeline import parallel_cutoff
from nyc_taxi_pipeline.parallel_cutoff import enqueue_final_correction, publish_ready_stream_windows, seal
from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as fixture
from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, rows
from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository


def main():
    tag = uuid4().hex[:12]
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        path = Path(folder)/"workers.yaml"
        path.write_text(yaml.safe_dump(dict(
            ingestion_config=str(Path("configs/parallel.example.yaml").resolve()),
            mode="live",
            replay=dict(scope_id=tag,replay_id=tag),spark={"master":"local[2]","conf":{"spark.sql.shuffle.partitions":"2"}},
            storage={"root":"/verify/"+tag},kafka=dict(topic="raw."+tag,accepted_topic="accepted."+tag,
                state_topic="state."+tag,alerts_topic="alerts."+tag,partitions=2),
            batch={"separate_reconciliation": True},
            archive=dict(group_id="verify."+tag))), encoding="utf8")
        cfg=load_config(path)
        def command(script,*args):
            return [sys.executable,"scripts/"+script,*args,"--config",str(path)]
        def run(script,*args):
            subprocess.run(command(script,*args),check=True,timeout=600)
        ops=ReplayStateStore.from_config(cfg)
        db=ReplayStateStore.from_config(cfg,role="olap")
        ops.initialize()
        db.initialize()
        prepare_topics(cfg["kafka"])
        events=[fixture.ride(r,fixture.local("08:01"),zone=1) for r in "abcd"]
        for group in ("ab","c","d","e"):
            # Two simultaneous dropoffs in different zones, arriving before their pickup.
            events.extend(fixture.dropoff(group,r,fixture.local("08:04"),zone=2 if r=="b" else 1) for r in group)
            events.append(fixture.pickup(group,list(group),fixture.local("08:02"),zone=1))
        events.append(events[0])
        # Simulate a valid request arriving after the coordinator sampled Kafka
        # end offsets, while both writers were still catching up.
        events.append(fixture.ride("e",fixture.local("08:01"),zone=1))
        producer=KafkaProducer(bootstrap_servers=cfg["kafka"]["bootstrap_servers"],acks="all")
        ends={}
        for i,event in enumerate(events):
            meta=producer.send(cfg["kafka"]["topic"],partition=i%2,value=json.dumps(
                dict(event,scope_id=tag,replay_id=tag)).encode()).get(timeout=20)
            ends[meta.partition]=meta.offset+1
        producer.close()
        run("run_admission.py", "--available-now")
        worker=subprocess.Popen(command("run_event_archive.py","events"))
        stack.callback(worker.wait,15)
        stack.callback(worker.terminate)
        run("run_event_archive.py","journal","--once")
        import time
        start=fixture.at("08:00")
        cutoff=fixture.at("08:15")
        spans=[dict(topic=cfg["kafka"]["topic"],partition=p,offset_start=0,offset_end=n) for p,n in sorted(ends.items())]
        def wait_for_raw():
            for _ in range(90):
                with transaction(ops.dsn) as conn:
                    done=rows(conn,"SELECT coalesce(sum(offset_end-offset_start),0) n FROM archive_receipts WHERE scope_id=%s AND kind='events'",(tag,))[0]["n"]
                if done >= sum(s["offset_end"] for s in spans):
                    return
                time.sleep(1)
            raise TimeoutError("Archive did not catch up with the Kafka prefix")
        wait_for_raw()
        stale = [dict(s, offset_end=meta.offset) if s["partition"] == meta.partition else s for s in spans]
        assert seal(cfg,ops,db,start,cutoff,stale,[1,2],wait_for_stream=False) is False
        assert not ops.select("admission_final")
        with transaction(db.dsn) as conn:
            assert not rows(conn, "SELECT 1 FROM q1_publication WHERE scope_id=%s", (tag,))
        # Simulate an interrupted OLAP commit after Admission has pinned its input.
        original = parallel_cutoff._seal_admission
        def interrupt(*args):
            original(*args)
            raise InterruptedError("simulated OLAP interruption")
        with patch.object(parallel_cutoff, "_seal_admission", interrupt):
            try:
                seal(cfg,ops,db,start,cutoff,spans,[1,2],wait_for_stream=False)
            except InterruptedError:
                pass
            else:
                raise AssertionError("expected interruption")
        pin = ops.select("admission_final")[0]["payload"]
        assert seal(cfg,ops,db,start,cutoff,spans,[1,2],wait_for_stream=False)
        with transaction(db.dsn) as conn:
            uri=rows(conn,"SELECT snapshot_uri FROM mvp_cutoffs WHERE scope_id=%s",(tag,))[0]["snapshot_uri"]
        assert uri == pin["snapshot_uri"]
        run("run_batch.py","cycle","--snapshot",uri,"--range-start",start.isoformat(),"--zones","1,2")
        repository=StreamRepository(db,PostgresBatchRepository(db,cfg["baseline_scope_id"]))
        waiting = repository.read_reconciliation(tag, start)
        assert waiting["batch"]["status"] == "published", waiting
        assert waiting["stream"]["status"] == "pending", waiting
        assert not publish_ready_stream_windows(ops, db, [1, 2])
        run("run_q1.py", "s2", "--once")
        run("run_q1.py", "s1", "--once")
        assert publish_ready_stream_windows(ops, db, [1, 2])
        answer = repository.read_reconciliation(tag,start)
        result = answer["rows"]
        assert [(r["zone_id"],r["reconciliation_status"]) for r in result]==[(1,"equal"),(2,"equal")],result
        assert [r["batch_completed_trip_count"] for r in result] == [4, 1]
        assert answer["global"]["reconciliation_status"] == "equal", answer
        assert [answer["global"]["batch_"+k+"_count"] for k in ("request","pickup_trip","dropoff_request","completed_trip","shared_trip")]==[5,4,5,4,1]
        with transaction(db.dsn) as conn:
            assert rows(conn,"SELECT count(*) n FROM q1_final_trip WHERE scope_id=%s",(tag,))[0]["n"] == 4
        print("PASS W09: two final zones, one shared completion globally, independent Batch/Stream counts")

        producer=KafkaProducer(bootstrap_servers=cfg["kafka"]["bootstrap_servers"],acks="all")
        for request, clock in [("after-final","08:12"), ("next","08:15")]:
            event=fixture.ride(request,fixture.local(clock),zone=1,scope_id=tag,replay_id=tag)
            ack=producer.send(cfg["kafka"]["topic"],partition=0,value=json.dumps(event).encode()).get(timeout=20)
            if request == "after-final":
                late = (ack.topic,ack.partition,ack.offset)
        producer.close()
        run("run_admission.py", "--available-now")
        decision=ops.get("admission",late)
        assert (decision["decision"],decision["reason"]) == ("quarantined","late_after_final"),decision
        assert "accepted_payload" not in decision and not ops.get("accepted_delivery",late)
        assert ops.get("admission",(ack.topic,ack.partition,ack.offset))["decision"] == "accepted"
        run("run_q1.py", "s2", "--once")
        run("run_q1.py", "s1", "--once")
        run("run_event_archive.py","journal","--once")
        spans[0]["offset_end"]=ack.offset+1
        wait_for_raw()
        second=fixture.at("08:30")
        assert seal(cfg,ops,db,start,second,spans,[1,2])
        with transaction(db.dsn) as conn:
            uri=rows(conn,"SELECT snapshot_uri FROM mvp_cutoffs WHERE scope_id=%s AND cutoff=%s",
                     (tag,second))[0]["snapshot_uri"]
        run("run_batch.py","cycle","--snapshot",uri,"--range-start",start.isoformat(),"--zones","1,2")
        for window, expected in [(start,5),(cutoff,1)]:
            comparison = repository.read_reconciliation(tag,window)
            assert comparison["global"]["reconciliation_status"]=="equal",comparison
            assert comparison["global"]["stream_request_count"]==expected
            if window==cutoff:
                assert comparison["rows"][1]["batch_completed_trip_count"] == 0
                assert comparison["global"]["stream_completed_trip_count"] == 0
            zone=comparison["rows"][0]
            assert zone["reconciliation_status"]=="equal" and zone["batch_request_count"]==expected,zone
        with transaction(db.dsn) as conn:
            counts = rows(conn, """
                SELECT w.window_start, w.request_count
                FROM batch_window_counts w JOIN batch_runs b USING (scope_id,batch_version)
                WHERE w.scope_id=%s AND b.cutoff=%s AND w.zone_id=1 ORDER BY w.window_start
            """, (tag,second))
        assert counts == [{"window_start": cutoff, "request_count": 1}], counts
        print("PASS P01: pending extended, 08:12 quarantined after final, 08:15 accepted in next window")
        assert enqueue_final_correction(cfg, ops, db, start, second, spans)["status"] == "queued"
        run("run_batch.py", "watch", "--once", "--range-start", start.isoformat(), "--zones", "1,2")
        corrected = repository.read_reconciliation(tag, start)
        assert corrected["global"]["batch_request_count"] == 5, corrected
        assert corrected["global"]["reconciliation_status"] == "equal", corrected
        assert corrected["correction"]["global"]["current_request_count"] == 6, corrected
        assert corrected["correction"]["global"]["delta_request_count"] == 1, corrected
        assert db.get("batch_correction_request", "final")["status"] == "published"
        assert ops.get("admission", late) == decision
        print("PASS V3: approved late event creates a Batch-only version and preserves original reconciliation")


if __name__=="__main__":
    main()
