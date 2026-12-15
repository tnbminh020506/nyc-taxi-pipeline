"""Verify cross-partition H3 matching, committed pickup and simulator restart through the workers."""
import json
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import requests
import yaml
from kafka import KafkaProducer

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.kafka_publisher import prepare_topics
from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore,rows


def main():
    tag=uuid4().hex[:12]
    now=datetime.now(timezone.utc).isoformat()
    with tempfile.TemporaryDirectory() as folder, ExitStack() as stack:
        cfgpath=Path(folder)/"workers.yaml"
        cfgpath.write_text(yaml.safe_dump(dict(ingestion_config=str(Path("configs/parallel.example.yaml").resolve()),
            replay=dict(scope_id=tag,replay_id=tag),clock=dict(simulation_start=now,wall_start=now,speed=1),
            kafka=dict(topic="raw."+tag,accepted_topic="accepted."+tag,state_topic="state."+tag,
            alerts_topic="alerts."+tag,partitions=2),api=dict(port=8099))), encoding="utf8")
        config=load_config(cfgpath)
        ops=ReplayStateStore.from_config(config)
        ops.initialize()
        prepare_topics(config["kafka"])
        children={}
        def start(role):
            cmd=["run_api.py","--api-port","8099","--dispatch"] if role=="api" else ["run_dispatch_worker.py","--role",role]
            proc=subprocess.Popen([sys.executable,"scripts/"+cmd[0],*cmd[1:],"--config",str(cfgpath)])
            stack.callback(proc.wait,10)
            stack.callback(proc.terminate)
            children[role]=proc
        def wait(query):
            deadline=time.monotonic()+100
            while time.monotonic()<deadline:
                for role,proc in children.items():
                    assert proc.poll() is None,(role,proc.returncode)
                with transaction(ops.dsn) as conn:
                    result=rows(conn,query,(tag,))
                    if result:
                        return result
                time.sleep(0.25)
            raise TimeoutError(query)
        for role in ("api","intake","outbox","q2","pickup","dropoff"):
            start(role)
        producer=KafkaProducer(bootstrap_servers=config["kafka"]["bootstrap_servers"],acks="all")
        for i,rid in enumerate(("a","b")):
            event=dict(event_type="ride_requested",requested_at=now,scope_id=tag,replay_id=tag,request_id=rid,
                pickup_zone_id=1,dropoff_zone_id=1,pickup_lon=-74.002+i*0.002,pickup_lat=40.70,
                dropoff_lon=-74.001,dropoff_lat=40.71,source_duration_seconds=45+i,match_eligible=True)
            producer.send("accepted."+tag,value=json.dumps(event).encode(),partition=i).get(timeout=10)
        producer.close()
        proposal=wait("SELECT * FROM match_proposals WHERE replay_id=%s AND status='pending'")[0]
        url = f"http://localhost:8099/replays/{tag}/proposals/{proposal['proposal_id']}"
        decision = dict(decision="accept", expected_version=proposal["version"], idempotency_key="fixture",
                        consent_references=dict(a="A", b="B"))
        response = requests.post(url + "/decision", json=decision, timeout=10)
        assert response.ok,response.text
        accepted = response.json()
        assert accepted["trip"] is None and accepted["proposal"]["solo_until"], accepted
        wait("SELECT 1 FROM scheduled_events WHERE replay_id=%s GROUP BY replay_id HAVING count(*)=2")
        assert requests.get(url, timeout=10).json()["trip"] is not None
        retry = requests.post(url + "/decision", json=decision, timeout=10)
        assert retry.ok and retry.json() == accepted, retry.text
        proc=children.pop("dropoff")
        proc.terminate()
        proc.wait(timeout=10)
        wait("SELECT 1 FROM q2_request_state WHERE scope_id=%s GROUP BY scope_id HAVING count(*)=2 AND count(home)=0")
        start("dropoff")
        wait("SELECT 1 FROM scheduled_events WHERE replay_id=%s AND status='acked' GROUP BY replay_id HAVING count(*)=2")
        print("PASS: separate partitions, API consent, committed pickup, cache tombstones, restart and 2 Kafka dropoffs")


if __name__=="__main__":
    main()
