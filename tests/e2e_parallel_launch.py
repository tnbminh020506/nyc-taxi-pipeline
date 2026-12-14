"""Smoke-test the default supervisor, Replay and Batch publication at --until."""
import subprocess
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

import yaml
from e2e_replay import fixture_config,source_server
from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.hdfs_store.manifest import publish_datasets
from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore,rows


def main():
    config=load_config("configs/parallel.example.yaml")
    tag=uuid4().hex[:12]
    with tempfile.TemporaryDirectory() as folder,source_server() as server:
        root=Path(folder)
        fixture_config(config,server,root,tag)
        config.pop("_root",None)
        config["api"].update(host="127.0.0.1",port=8097)
        config["replay"].update(scope_id=tag,replay_id=tag)
        config["baseline_scope_id"]="history-"+tag
        config["clock"].update(speed=12)
        config["spark"].update(master="local[2]")
        config["spark"]["conf"].update({"spark.sql.shuffle.partitions":"2","spark.driver.memory":"512m"})
        config["kafka"].update(accepted_topic="accepted."+tag,state_topic="state."+tag,partitions=2)
        config["archive"]["group_id"]="archive."+tag
        path=root/"config.yaml"
        path.write_text(yaml.safe_dump(config),encoding="utf8")
        manifest=publish_datasets(load_config(path))["manifest_uri"]
        subprocess.run([sys.executable,"scripts/run_mvp.py","--config",str(path),"--manifest",manifest,
                        "--until","2025-01-20T08:15:00-05:00"],check=True,timeout=650)
        db=ReplayStateStore.from_config(config,role="olap")
        with transaction(db.dsn) as conn:
            total=rows(conn,"SELECT sum(request_count) AS n FROM batch_window_counts WHERE scope_id=%s",(tag,))[0]["n"]
        assert total==5,total
        print("PASS: default supervisor published five replay requests and stopped after --until")


if __name__=="__main__":
    main()
