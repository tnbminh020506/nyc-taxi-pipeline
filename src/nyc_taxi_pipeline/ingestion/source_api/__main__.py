"""Guide 01: collect one source role locally for inspection, without publishing ready."""

import json
import shutil
from pathlib import Path

import requests

from ..cli import config_parser
from ..common import write_json
from ..config import dataset_ranges, load_config
from . import collect_pages
from .tlc import monthly_files, validate_original
from .zones import stage_zone_source


def main():
    parser = config_parser(__doc__)
    parser.add_argument("--role", choices=("history", "replay", "zone_lookup", "zone_boundaries"), required=True)
    parser.add_argument("--output", type=Path, required=True, help="New directory for the collected source")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    config = load_config(args.config)
    if args.role.startswith("zone_"):
        path, identifiers, metadata = stage_zone_source(config, args.role, args.output)
        result = {"path": str(path), "zone_count": len(identifiers),
                  **{key: str(value) for key, value in metadata.items()}}
    elif config.get("source", {}).get("kind", "api") == "api":
        pages, result = collect_pages(config, dataset_ranges(config)[args.role], args.output)
        result["files"] = [str(path) for path in pages]
    else:
        result = {"files": []}
        for month, source in monthly_files(config, dataset_ranges(config)[args.role]).items():
            target = args.output / f"yellow_tripdata_{month}.parquet"
            if isinstance(source, str):
                with requests.get(source, stream=True, timeout=(8, 60)) as response:
                    response.raise_for_status()
                    with target.open("wb") as handle:
                        for chunk in response.iter_content(1024 * 1024):
                            handle.write(chunk)
            else:
                shutil.copyfile(source, target)
            validate_original(target)
            result["files"].append(str(target))
    write_json(args.output / "source.json", result)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
