"""Measure Admission against real Kafka and PostgreSQL before running a whole-system soak."""
import argparse
from multiprocessing import get_context
from concurrent.futures import ProcessPoolExecutor
import json
import time
from collections import Counter, deque
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from kafka import KafkaProducer

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.kafka_publisher import prepare_topics
from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as fixture
from nyc_taxi_pipeline.pipeline.spark_session import build_spark
from nyc_taxi_pipeline.pipeline.stream.partitioned_admission import start


def publish(kafka,tag,worker,rate,duration,t0):
    producer=KafkaProducer(bootstrap_servers=kafka["bootstrap_servers"],acks="all",linger_ms=10,batch_size=65536)
    futures=deque()
    counts=Counter()
    total_bytes=sent=0
    time.sleep(max(0,t0-time.monotonic()))
    while time.monotonic()-t0<duration:
        now=datetime.now(timezone.utc).isoformat()
        ids=[f"{worker}-{sent}-{i}" for i in range(5)]
        group=[fixture.ride(r,now) for r in ids]
        for members in (ids[:2],*([r] for r in ids[2:])):
            group.append(fixture.pickup(members[0],members,now))
            group.extend(fixture.dropoff(members[0],r,now) for r in members)
        for event in group:
            event.update(scope_id=tag,replay_id=tag,source_kind="live")
            key=(event.get("trip_id") or event["request_id"]).encode()
            payload=json.dumps(event,separators=(",",":")).encode()
            futures.append(producer.send(kafka["topic"],key=key,value=payload))
            if len(futures)>=2048:
                futures.popleft().get(timeout=30)
            total_bytes+=len(payload)
            counts[event["event_type"]]+=1
            sent+=1
        delay=t0+sent/rate-time.monotonic()
        if delay>0:
            time.sleep(delay)
    for future in futures:
        future.get(timeout=30)
    producer.close()
    return sent,total_bytes,counts,time.monotonic()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config",type=Path,default=Path("configs/load.example.yaml"))
    parser.add_argument("--rate",type=int,default=10000)
    parser.add_argument("--seconds",type=int,default=15)
    parser.add_argument("--drain-seconds",type=int,default=60)
    parser.add_argument("--producers",type=int,default=4)
    args=parser.parse_args()
    if min(args.rate,args.seconds,args.drain_seconds,args.producers)<=0:
        parser.error("Rate and durations must be positive")
    cfg=load_config(args.config)
    tag="load-"+uuid4().hex[:12]
    cfg["replay"].update(scope_id=tag,replay_id=tag)
    kafka=cfg["kafka"]
    for key in ("topic","accepted_topic","alerts_topic","state_topic"):
        kafka[key]=f"{tag}.{key}"
    prepare_topics(kafka)
    spark=build_spark("Admission load "+tag,**cfg["spark"])
    query=None
    producer=None
    try:
        query=start(spark,cfg)
        with ProcessPoolExecutor(max_workers=args.producers,mp_context=get_context("spawn")) as workers:
            t0=time.monotonic()+5
            publishes=[workers.submit(publish,kafka,tag,i,args.rate/args.producers,args.seconds,t0) for i in range(args.producers)]
            results=[job.result() for job in publishes]
        sent=sum(r[0] for r in results)
        total_bytes=sum(r[1] for r in results)
        counts=sum((r[2] for r in results),Counter())
        elapsed=max(r[3] for r in results)-t0
        batches={}
        deadline=time.monotonic()+args.drain_seconds
        while query.isActive:
            for p in query.recentProgress:
                if p["numInputRows"]:
                    batches[p["batchId"]]=(p["numInputRows"],p["durationMs"]["triggerExecution"])
            if sum(n for n,_ in batches.values())>=sent or time.monotonic()>=deadline:
                break
            time.sleep(1)
        if not query.isActive:
            query.awaitTermination()
        total=sum(n for n,_ in batches.values())
        seconds=sum(ms for _,ms in batches.values())/1000
        print(json.dumps(dict(scope=tag,partitions=kafka["partitions"],target=args.rate,sent=sent,acked_input_per_second=sent/elapsed,
            payload_mean_bytes=total_bytes/sent,event_counts=counts,matched_trip_fraction=0.25,hotspot_fraction=1,
            duplicate_fraction=0,late_fraction=0,admission_checkpointed=total,backlog=sent-total,
            admission_processing_per_second=total/seconds if seconds else 0,batches=batches)),flush=True)
    finally:
        if producer:
            producer.close()
        if query and query.isActive:
            query.stop()
        spark.stop()


if __name__=="__main__":
    main()
