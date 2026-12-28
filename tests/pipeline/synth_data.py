"""Dữ liệu TLC tổng hợp cho bộ test tải: tệp Parquet tháng, danh mục vùng và ranh giới GeoJSON.

Dữ liệu đi đúng đường sản phẩm: ``source.files`` (Parquet tháng) → ``publish_datasets`` (HDFS + manifest) →
``iter_requests`` → topic raw. Không cần internet.

* Mật độ ``rate`` (chuyến mỗi giây mô phỏng) là đòn bẩy tải: với ``speed = 1`` tốc độ thật bằng mật độ.
* 60% điểm đón nằm trong vùng 161 (ô khoảng 1 km), phần còn lại rải ra năm vùng kế bên; điểm trả rải trong sáu vùng,
  nên một phần đáng kể request có partner trong bán kính 500 m ở cả hai đầu.

Chạy thử: ``python tests/pipeline/synth_data.py`` (sinh 20 giây dữ liệu vào thư mục tạm).
"""
from __future__ import annotations

import csv
import json
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Sequence, Tuple
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
ZONES: Dict[int, Tuple[float, float, float, float]] = {  # lat_min, lat_max, lon_min, lon_max
    161: (40.7530, 40.7630, -73.9910, -73.9800),
    162: (40.7630, 40.7730, -73.9910, -73.9800),
    163: (40.7430, 40.7530, -73.9910, -73.9800),
    164: (40.7530, 40.7630, -73.9800, -73.9690),
    230: (40.7630, 40.7730, -73.9800, -73.9690),
    231: (40.7430, 40.7530, -73.9800, -73.9690),
}
PICKUP_WEIGHTS = {161: 0.60, 162: 0.10, 163: 0.10, 164: 0.08, 230: 0.06, 231: 0.06}
DROPOFF_WEIGHTS = {161: 0.15, 162: 0.15, 163: 0.10, 164: 0.10, 230: 0.30, 231: 0.20}
HISTORY_START = datetime(2025, 1, 6, 8, 0, tzinfo=NY)  # thứ Hai, 2 giờ lịch sử
HISTORY_END = datetime(2025, 1, 6, 10, 0, tzinfo=NY)
REPLAY_START = datetime(2025, 1, 20, 8, 0, tzinfo=NY)  # thứ Hai thứ ba


def write_zone_files(directory: Path) -> Tuple[Path, Path]:
    lookup = directory / "taxi_zone_lookup.csv"
    with lookup.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        for zone in ZONES:
            writer.writerow([zone, "Manhattan", f"Synthetic {zone}", "Yellow Zone"])
    features = []
    for zone, (lat0, lat1, lon0, lon1) in ZONES.items():
        ring = [[lon0, lat0], [lon1, lat0], [lon1, lat1], [lon0, lat1], [lon0, lat0]]
        features.append({"type": "Feature", "properties": {"LocationID": zone},
                         "geometry": {"type": "Polygon", "coordinates": [ring]}})
    boundaries = directory / "zones.geojson"
    boundaries.write_text(json.dumps({"type": "FeatureCollection", "features": features}), encoding="utf-8")
    return lookup, boundaries


def _choose(rng, weights: Dict[int, float], count: int):
    import numpy as np

    zones = np.array(list(weights))
    probabilities = np.array(list(weights.values()), dtype=float)
    return rng.choice(zones, size=count, p=probabilities / probabilities.sum())


def _points(rng, zones, count: int):
    import numpy as np

    lat, lon = np.empty(count), np.empty(count)
    for zone, (lat0, lat1, lon0, lon1) in ZONES.items():
        mask = zones == zone
        n = int(mask.sum())
        lat[mask] = rng.uniform(lat0, lat1, n)
        lon[mask] = rng.uniform(lon0, lon1, n)
    return lat, lon


def _trips(rng, start: datetime, steps: Sequence[Tuple[float, float]]):
    """``steps``: (chuyến/giây, số giây). Trả cột numpy; thời điểm đón là giờ địa phương (naive) như TLC."""
    import numpy as np

    offsets = []
    cursor = 0.0
    for rate, seconds in steps:
        count = int(round(rate * seconds))
        offsets.append(cursor + np.sort(rng.uniform(0, seconds, count)))
        cursor += seconds
    seconds = np.concatenate(offsets) if offsets else np.empty(0)
    count = len(seconds)
    origin = start.astimezone(NY).replace(tzinfo=None)
    pickup = np.datetime64(origin, "us") + (seconds * 1e6).astype("timedelta64[us]")
    duration = rng.uniform(300, 1500, count)
    dropoff = pickup + (duration * 1e6).astype("timedelta64[us]")
    pu_zone, do_zone = _choose(rng, PICKUP_WEIGHTS, count), _choose(rng, DROPOFF_WEIGHTS, count)
    pu_lat, pu_lon = _points(rng, pu_zone, count)
    do_lat, do_lon = _points(rng, do_zone, count)
    return {"tpep_pickup_datetime": pickup, "tpep_dropoff_datetime": dropoff, "PULocationID": pu_zone.astype("int32"),
            "DOLocationID": do_zone.astype("int32"), "pickup_latitude": pu_lat, "pickup_longitude": pu_lon,
            "dropoff_latitude": do_lat, "dropoff_longitude": do_lon}


def write_monthly_parquet(path: Path, replay_steps: Sequence[Tuple[float, float]], *, history_rate: float = 5.0,
                          seed: int = 2025) -> Dict[str, int]:
    """Một tệp ``yellow_tripdata_2025-01.parquet`` giả gồm cả cửa sổ lịch sử và cửa sổ replay."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    rng = np.random.default_rng(seed)
    history = _trips(rng, HISTORY_START, [(history_rate, (HISTORY_END - HISTORY_START).total_seconds())])
    replay = _trips(rng, REPLAY_START, replay_steps)
    columns = {name: np.concatenate([history[name], replay[name]]) for name in history}
    table = pa.table({
        "tpep_pickup_datetime": pa.array(columns["tpep_pickup_datetime"], type=pa.timestamp("us")),
        "tpep_dropoff_datetime": pa.array(columns["tpep_dropoff_datetime"], type=pa.timestamp("us")),
        "PULocationID": pa.array(columns["PULocationID"]), "DOLocationID": pa.array(columns["DOLocationID"]),
        "pickup_latitude": pa.array(columns["pickup_latitude"]), "pickup_longitude": pa.array(columns["pickup_longitude"]),
        "dropoff_latitude": pa.array(columns["dropoff_latitude"]), "dropoff_longitude": pa.array(columns["dropoff_longitude"]),
    })
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, compression="zstd", row_group_size=100_000)
    return {"history_rows": len(history["PULocationID"]), "replay_rows": len(replay["PULocationID"])}


def round_up_to_window(seconds: float) -> timedelta:
    """Độ dài cửa sổ replay làm tròn lên bội của 15 phút (yêu cầu của ``run_mvp.py``)."""
    windows = max(1, int(-(-seconds // 900)))
    return timedelta(seconds=900 * windows)


def replay_range(steps: Sequence[Tuple[float, float]]) -> Tuple[str, str]:
    total = sum(seconds for _, seconds in steps)
    return REPLAY_START.isoformat(), (REPLAY_START + round_up_to_window(total)).isoformat()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        lookup, boundaries = write_zone_files(root)
        counts = write_monthly_parquet(root / "yellow_tripdata_2025-01.parquet", [(50, 10), (100, 10)])
        print(counts, replay_range([(50, 10), (100, 10)]), lookup.name, boundaries.name)
        assert counts["replay_rows"] == 1500
