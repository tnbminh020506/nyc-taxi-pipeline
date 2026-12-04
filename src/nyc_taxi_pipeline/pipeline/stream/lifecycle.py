# 2.3 · Stream 3: vòng đời trip.
# Guide: docs/guide/pipeline/05-ride-matching.md
#
# TODO: không dùng module này. Cập nhật trip từ pickup_completed/dropoff_completed nằm ở
# pipeline/stream/ride_matching.py (record_pickup, record_dropoff của kho, gọi từ process_matching_batch):
# chuyển trạng thái trip phải xảy ra dưới cùng khóa/giao dịch với dữ liệu điều phối.
"""Module không dùng.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.lifecycle``
"""


def _demo() -> None:
    print("Module này không được dùng: vòng đời trip nằm ở pipeline/stream/ride_matching.py.")
    print("Chạy thử: python -m nyc_taxi_pipeline.pipeline.stream.ride_matching")


if __name__ == "__main__":
    _demo()
