# 2.3 · Version của writer stream, giữ qua restart và tăng khi đổi checkpoint.
# Guide: docs/guide/contracts.md, mục "Bản ghi phút và serving view 60 phút" (thế hệ/version qua restart)
"""``update_version`` cho các writer ghi tổng tuyệt đối vào kho.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.writer_version``

Kho bỏ qua bản ghi có version nhỏ hơn bản đã lưu. Chỉ dùng ``batch_id`` thì khi xóa checkpoint,
``batch_id`` quay về 0 và mọi bản ghi mới bị bỏ. Vì vậy version ghép thêm **thế hệ writer**: một số
tạo một lần khi checkpoint còn mới và lưu ngay trong thư mục checkpoint, nên mất cùng checkpoint.
"""
from __future__ import annotations

import time
from typing import Callable

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession

GENERATION_FILE = "writer_generation"
BATCHES_PER_GENERATION = 1_000_000_000


def update_version(writer_generation: int, batch_id: int) -> int:
    """``writer_generation * 1_000_000_000 + batch_id``.

    * Retry cùng lô trên cùng checkpoint cho **cùng** version.
    * Lô sau cho version lớn hơn.
    * Checkpoint mới (thế hệ lớn hơn) cho version lớn hơn mọi version của checkpoint cũ, kể cả ở
      ``batch_id = 0``.

    Thế hệ là epoch giây nên giá trị còn nằm trong ``bigint`` 64 bit. Điều kiện: đồng hồ máy chạy
    driver không lùi giữa hai lần tạo checkpoint, và hai checkpoint không được tạo trong cùng một giây.
    """
    if writer_generation < 0:
        raise ValueError(f"writer_generation phải không âm, nhận {writer_generation}")
    if not 0 <= batch_id < BATCHES_PER_GENERATION:
        raise ValueError(f"batch_id phải trong [0, {BATCHES_PER_GENERATION}), nhận {batch_id}")
    return writer_generation * BATCHES_PER_GENERATION + batch_id


def _create_new(fs, path, text: str) -> None:
    """Tạo file với nội dung ``text``, **không ghi đè**. File đã tồn tại thì giữ nguyên."""
    try:
        stream = fs.create(path, False)
    except Py4JJavaError:
        if fs.exists(path):  # Tiến trình khác vừa tạo: dùng giá trị của họ.
            return
        raise
    try:
        stream.write(bytearray(text, "ascii"))
    finally:
        stream.close()


def load_writer_generation(
    spark: SparkSession, checkpoint_location: str, clock: Callable[[], float] = time.time
) -> int:
    """Thế hệ writer của checkpoint: đọc lại nếu đã có, chưa có thì tạo bằng epoch giây UTC hiện tại.

    Đọc và ghi qua Hadoop FileSystem của phiên Spark nên dùng được với HDFS và đường dẫn cục bộ.
    File rỗng hoặc hỏng thì báo lỗi, không tự tạo lại: tạo lại có thể sinh version nhỏ hơn bản đã ghi.
    """
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(checkpoint_location, GENERATION_FILE)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        _create_new(fs, path, str(int(clock())))
    stream = fs.open(path)
    try:
        text = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8").strip()
    finally:
        stream.close()
    if not text.isdigit() or int(text) <= 0:
        raise ValueError(f"{path.toString()} không chứa thế hệ writer hợp lệ: {text!r}. Kiểm tra checkpoint.")
    return int(text)


def _demo() -> None:
    import tempfile

    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    print(f"update_version(3, 7) = {update_version(3, 7)}")
    assert update_version(3, 7) == 3_000_000_007 and update_version(4, 0) > update_version(3, 999)
    spark = build_spark("demo-writer-version", master="local[2]", log_level="ERROR",
                        conf={"spark.ui.enabled": "false"})
    try:
        with tempfile.TemporaryDirectory() as checkpoint:
            first = load_writer_generation(spark, checkpoint, clock=lambda: 1000)
            again = load_writer_generation(spark, checkpoint, clock=lambda: 2000)
            with open(f"{checkpoint}/{GENERATION_FILE}", encoding="ascii") as handle:
                text = handle.read()
            print(f"file {GENERATION_FILE} = {text}; đọc lại sau restart = {again}")
            assert (first, again, text) == (1000, 1000, "1000")
        print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
