"""Verify a v2 HDFS handoff in an independent consumer process."""

import json
from pathlib import Path

from _ingestion_cli import config_parser
from nyc_taxi_pipeline.ingestion.common import write_json
from nyc_taxi_pipeline.ingestion.config import hdfs_root, load_config
from nyc_taxi_pipeline.ingestion.handoff import inspect_manifest
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS


def main():
    parser = config_parser(__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    config = load_config(args.config)
    hdfs_root(config)
    with WebHDFS(config) as store:
        report = {"status": "passed", **inspect_manifest(store, args.manifest)}
    if args.report:
        write_json(args.report, report)
    print(json.dumps(report, ensure_ascii=True))


if __name__ == "__main__":
    main()
