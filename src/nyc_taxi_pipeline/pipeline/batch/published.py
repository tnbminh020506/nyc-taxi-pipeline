# 2.2 · Bản công bố của batch dưới dạng file, dùng chung cho run_batch, run_stream và run_api.
# Guide: docs/guide/pipeline/09-batch-summary.md; docs/guide/contracts.md (batch_runs)
#
# TODO: kho thật của warehouse/ (Bảo) thay toàn bộ module này; chỉ dùng vì kho giả nằm trong một tiến trình
# (decisions.md G30).
"""Ghi và đọc các bảng đã công bố trên ổ cục bộ hoặc HDFS.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.published``

Hai cách bố trí thư mục
-----------------------
* **Một lượt** (``run_batch.py cycle``): ``<output>/<tên bảng>/``, bị ghi đè mỗi lượt. ``batch_runs`` được
  ghi **cuối cùng** nên làm dấu đã xong.
* **Nhiều phiên bản** (``run_batch.py watch``): ``<output>/<batch_version>/<tên bảng>/``, rồi tệp dấu
  ``<output>/<batch_version>/_published.json``, rồi tệp con trỏ ``<output>/latest``. Một phiên bản chỉ được
  coi là đã công bố khi có tệp dấu. ``seq`` trong tệp dấu là thứ tự công bố.

:class:`BatchOutputLoader` đọc cả hai cách và nạp phiên bản mới vào kho giả của stream.
"""
from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import common as C
from nyc_taxi_pipeline.pipeline.batch import daily_pickup_average as DP
from nyc_taxi_pipeline.pipeline.batch import demand_gradients as DG
from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB
from nyc_taxi_pipeline.pipeline.batch import staging as S
from nyc_taxi_pipeline.pipeline.batch import window_summary as WS

log = logging.getLogger(__name__)

Row = Dict[str, Any]

TABLE_RUNS = "batch_runs"
MARKER = "_published.json"
LATEST = "latest"
_RUN_TIMESTAMPS = ("cutoff", "snapshot_cutoff")
_RUN_JSON = ("archive_offset_ranges", "coverage")
RUNS_SCHEMA = T.StructType(
    [
        T.StructField(name, T.TimestampType() if name in _RUN_TIMESTAMPS else T.StringType())
        for name in S.BATCH_RUN_COLUMNS
    ]
)


# ---------------------------------------------------------------------------
# Hệ tệp (Hadoop FileSystem của phiên Spark: dùng được với HDFS và đường dẫn cục bộ)
# ---------------------------------------------------------------------------
class Files:
    def __init__(self, spark: SparkSession) -> None:
        self._jvm = spark._jvm
        self._conf = spark._jsc.hadoopConfiguration()

    def _path(self, uri: str) -> Tuple[Any, Any]:
        path = self._jvm.org.apache.hadoop.fs.Path(uri)
        return path.getFileSystem(self._conf), path

    def exists(self, uri: str) -> bool:
        fs, path = self._path(uri)
        return fs.exists(path)

    def entries(self, uri: str) -> List[Tuple[str, bool, int, int]]:
        """(tên, là thư mục, thời điểm sửa, kích thước) trong thư mục; không có thì rỗng."""
        fs, path = self._path(uri)
        if not fs.exists(path):
            return []
        return sorted(
            (s.getPath().getName(), s.isDirectory(), s.getModificationTime(), s.getLen()) for s in fs.listStatus(path)
        )

    def read_text(self, uri: str) -> str:
        fs, path = self._path(uri)
        stream = fs.open(path)
        try:
            return self._jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
        finally:
            stream.close()

    def write_text(self, uri: str, text: str) -> None:
        """Ghi qua tệp tạm rồi đổi tên, nên người đọc không thấy tệp dở dang."""
        fs, path = self._path(uri)
        temporary = self._jvm.org.apache.hadoop.fs.Path(uri + ".tmp")
        stream = fs.create(temporary, True)
        try:
            stream.write(bytearray(text, "utf-8"))
        finally:
            stream.close()
        fs.delete(path, False)
        if not fs.rename(temporary, path):
            raise OSError(f"Không đổi tên được {uri}.tmp thành {uri}")


# ---------------------------------------------------------------------------
# Ghi
# ---------------------------------------------------------------------------
def published_tables(
    repository: S.InMemoryStagingRepository, scope_id: str, batch_version: str
) -> Dict[str, Tuple[List[Row], T.StructType]]:
    """{tên bảng: (dòng, schema)} của một version đã công bố; ``batch_runs`` đứng cuối."""
    run = repository.batch_run(scope_id, batch_version)
    for name in _RUN_JSON:
        run[name] = json.dumps(run[name], ensure_ascii=False, sort_keys=True)
    gradients, series = repository.published_gradients(scope_id, batch_version)
    return {
        S.TABLE_WINDOWS: (repository.published_window_counts(scope_id, batch_version), WS.WINDOW_COUNT_SCHEMA),
        S.TABLE_BASELINE: (repository.published_baselines(scope_id, batch_version), HB.BASELINE_SCHEMA),
        S.TABLE_GRADIENTS: (gradients, DG.GRADIENT_SCHEMA),
        S.TABLE_SERIES: (series, DG.STATUS_SCHEMA),
        S.TABLE_DAILY: (repository.published_daily_pickups(scope_id, batch_version), DP.DAILY_SCHEMA),
        TABLE_RUNS: ([run], RUNS_SCHEMA),
    }


def write_table(spark: SparkSession, rows: Sequence[Row], schema: T.StructType, output_uri: str, fmt: str) -> None:
    """Ghi đè một bảng. CSV: một file có header, timestamp là chuỗi ISO có offset New York."""
    frame = spark.createDataFrame([tuple(r[c] for c in schema.fieldNames()) for r in rows], schema).coalesce(1)
    if fmt == "parquet":
        frame.write.mode("overwrite").parquet(output_uri)
        return
    for column in schema.fields:
        if isinstance(column.dataType, T.TimestampType):
            frame = frame.withColumn(column.name, P.format_iso(frame[column.name]))
    # Dấu nháy trong ô (cột JSON của batch_runs) được nhân đôi theo RFC 4180, như COPY của PostgreSQL đọc.
    frame.write.mode("overwrite").option("header", True).option("escape", '"').csv(output_uri)


def write_published(
    spark: SparkSession, tables: Dict[str, Tuple[List[Row], T.StructType]], output: str, fmt: str
) -> None:
    """Ghi mọi bảng vào ``output/<tên bảng>/``, ``batch_runs`` sau cùng."""
    for name in sorted(tables, key=lambda n: n == TABLE_RUNS):
        rows, schema = tables[name]
        write_table(spark, rows, schema, f"{output.rstrip('/')}/{name}", fmt)


# ---------------------------------------------------------------------------
# Đọc
# ---------------------------------------------------------------------------
@dataclass
class PublishedRun:
    """Một phiên bản đã công bố. Timestamp là ``datetime`` UTC; ``batch_run`` có hai cột JSON đã giải mã."""

    seq: int  # thứ tự công bố, lớn hơn là mới hơn
    batch_run: Row
    baselines: List[Row] = field(default_factory=list)
    gradients: List[Row] = field(default_factory=list)
    series: List[Row] = field(default_factory=list)
    daily: List[Row] = field(default_factory=list)

    @property
    def scope_id(self) -> str:
        return self.batch_run["scope_id"]

    @property
    def batch_version(self) -> str:
        return self.batch_run["batch_version"]


def read_rows(spark: SparkSession, files: Files, directory: str, schema: T.StructType) -> List[Row]:
    """Đọc một bảng CSV hoặc Parquet. Thư mục phải tồn tại; không có file dữ liệu nghĩa là bảng rỗng."""
    if not files.exists(directory):
        raise FileNotFoundError(f"Thiếu bảng đã công bố: {directory}")
    names = [n for n, is_dir, _, _ in files.entries(directory) if not is_dir and not n.startswith(("_", "."))]
    if not names:
        return []
    if all(n.endswith(".parquet") for n in names):
        frame = spark.read.parquet(directory)
    elif all(n.endswith(".csv") for n in names):
        frame = (
            spark.read.schema(schema)
            .option("header", True)
            .option("enforceSchema", False)
            .option("escape", '"')
            .option("mode", "FAILFAST")
            .csv(directory)
        )
    else:
        raise ValueError(f"{directory} phải chứa toàn file .csv hoặc toàn file .parquet, tìm thấy {names[:3]}")
    P.ensure_business_timezone(spark)
    columns = schema.fieldNames()
    timestamps = [f.name for f in schema.fields if isinstance(f.dataType, T.TimestampType)]
    order = [c for c in ("scope_id", "batch_version", "zone_id", "business_date", "applies_on", "baseline_type",
                         "slot_15m", "pair_index") if c in columns]
    return C.python_rows(frame, columns, timestamps, order)


def read_published(spark: SparkSession, files: Files, directory: str, seq: int) -> PublishedRun:
    """Đọc một thư mục chứa các bảng của **một** phiên bản đã công bố."""
    base = directory.rstrip("/")
    runs = read_rows(spark, files, f"{base}/{TABLE_RUNS}", RUNS_SCHEMA)
    if len(runs) != 1 or runs[0]["publication_status"] != S.RUN_PUBLISHED:
        raise ValueError(f"{base}: batch_runs phải có đúng một dòng published, nhận {len(runs)} dòng")
    run = runs[0]
    for name in _RUN_JSON:
        run[name] = json.loads(run[name])
    tables = {
        key: read_rows(spark, files, f"{base}/{table}", schema)
        for key, table, schema in (
            ("baselines", S.TABLE_BASELINE, HB.BASELINE_SCHEMA),
            ("gradients", S.TABLE_GRADIENTS, DG.GRADIENT_SCHEMA),
            ("series", S.TABLE_SERIES, DG.STATUS_SCHEMA),
            ("daily", S.TABLE_DAILY, DP.DAILY_SCHEMA),
        )
    }
    for key, rows in tables.items():
        foreign = [r for r in rows if r["batch_version"] != run["batch_version"] or r["scope_id"] != run["scope_id"]]
        if foreign:
            raise ValueError(f"{base}: bảng {key} có dòng của phiên bản khác batch_runs (đang được ghi lại?)")
    return PublishedRun(seq, run, **tables)


def read_pointer(files: Files, output: str) -> Optional[Row]:
    """Nội dung tệp ``latest`` của thư mục nhiều phiên bản, ``None`` nếu chưa có."""
    uri = f"{output.rstrip('/')}/{LATEST}"
    return json.loads(files.read_text(uri)) if files.exists(uri) else None


class BatchOutputLoader:
    """Nạp phiên bản mới từ ``root`` vào ``repository.load_published``.

    :meth:`refresh` rẻ khi không có gì mới (đọc con trỏ, hoặc liệt kê thư mục ``batch_runs``). Đọc lỗi
    (ví dụ thư mục đang bị ghi đè) thì ghi log, giữ dữ liệu cũ và thử lại ở lần sau.
    """

    def __init__(self, spark: SparkSession, root: str, repository: Any) -> None:
        self.spark = spark
        self.root = root.rstrip("/")
        self.repository = repository
        self._files = Files(spark)
        self._lock = threading.Lock()
        self._seen: Any = None  # dấu của lần nạp thành công gần nhất
        self._loaded: set = set()  # batch_version đã nạp
        self._count = 0

    def refresh(self) -> int:
        """Số phiên bản vừa nạp."""
        with self._lock:
            try:
                return self._load()
            except Exception:
                log.warning("Chưa nạp được bản công bố tại %s, giữ dữ liệu cũ", self.root, exc_info=True)
                return 0

    def _load(self) -> int:
        pointer = read_pointer(self._files, self.root)
        if pointer is not None:
            if pointer == self._seen:
                return 0
            pending = []
            for name, is_dir, _, _ in self._files.entries(self.root):
                marker = f"{self.root}/{name}/{MARKER}"
                if is_dir and name not in self._loaded and self._files.exists(marker):
                    pending.append((json.loads(self._files.read_text(marker))["seq"], name))
            for seq, name in sorted(pending):
                self._apply(read_published(self.spark, self._files, f"{self.root}/{name}", seq))
            self._seen = pointer
            return len(pending)
        runs_dir = f"{self.root}/{TABLE_RUNS}"
        signature = self._files.entries(runs_dir)
        if not signature or signature == self._seen:
            return 0
        run = read_published(self.spark, self._files, self.root, self._count + 1)
        added = 0
        if run.batch_version not in self._loaded:
            self._apply(run)
            added = 1
        self._seen = signature
        return added

    def _apply(self, run: PublishedRun) -> None:
        self.repository.load_published(run)
        self._loaded.add(run.batch_version)
        self._count += 1
        log.info(
            "Đã nạp bản công bố %s/%s: %d dòng baseline, %d dòng gradient", run.scope_id, run.batch_version,
            len(run.baselines), len(run.gradients),
        )


def _demo() -> None:
    import tempfile

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark
    from nyc_taxi_pipeline.pipeline.stream.request_repository import InMemoryStreamRepository

    spark = build_spark("demo-published", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        with tempfile.TemporaryDirectory() as root:
            staging = S.InMemoryStagingRepository()
            target = InMemoryStreamRepository()
            loader = BatchOutputLoader(spark, root, target)
            loaded = []
            for version in ("v1", "v2"):
                D.publish_sample(staging, version)
                write_published(spark, published_tables(staging, D.SCOPE, version), root, "csv")
                loaded.append((loader.refresh(), loader.refresh()))
                print(f"ghi {version}: nạp {loaded[-1][0]} bản, gọi lại nạp {loaded[-1][1]}")
            run = read_published(spark, Files(spark), root, 1)
            print(f"đọc lại: {run.batch_version}, {len(run.baselines)} baseline, {len(run.gradients)} gradient")
            assert loaded == [(1, 0), (1, 0)] and run.batch_version == "v2"
            assert (len(run.baselines), len(run.gradients)) == (2, 1)
            versions = [r["batch_version"] for r in target.published_batch_runs(D.SCOPE)]
            assert versions == ["v1", "v2"], versions
            print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
