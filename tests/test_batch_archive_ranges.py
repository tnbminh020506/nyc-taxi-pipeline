import os

import pytest

from nyc_taxi_pipeline.pipeline.batch.archive_input import (
    _contiguous_offset_quality, _filter_ranges, _in_ranges, _merged_ranges,
)


def span(partition, first, last):
    return dict(topic="raw", partition=partition, offset_start=first, offset_end=last)


def test_receipt_intervals_are_clipped_to_each_partition_and_counted_once():
    files = [("raw", 0, 0, 6), ("raw", 0, 6, 9), ("raw", 1, 0, 8)]
    assert _contiguous_offset_quality(files, [span(0, 1, 6), span(0, 4, 8), span(1, 6, 8)]) == {
        "raw_rows": 17, "rows_outside_ranges": 8, "duplicate_offset_rows": 0, "offsets": 9,
    }


def test_overlapping_receipts_require_exact_payload_comparison():
    assert _contiguous_offset_quality([("raw", 0, 0, 5), ("raw", 0, 4, 8)], [span(0, 0, 8)]) is None


def test_highest_offset_does_not_hide_a_gap():
    with pytest.raises(ValueError, match="thiếu offset"):
        _contiguous_offset_quality([("raw", 0, 0, 4), ("raw", 0, 5, 8)], [span(0, 0, 8)])


def test_archive_ranges_merge_only_within_same_partition():
    assert _merged_ranges([span(0, 3, 5), span(1, 3, 5), span(0, 0, 3), span(0, 4, 7)]) == [
        ("raw", 0, 0, 7), ("raw", 1, 3, 5),
    ]


@pytest.mark.skipif(os.name == "nt", reason="Local Windows sandbox cannot launch Spark Python workers")
def test_many_archive_ranges_filter_without_deep_spark_expression():
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("archive-range-filter", master="local[1]", log_level="ERROR",
                        conf={"spark.ui.enabled": "false"})
    try:
        ranges = [span(0, pos, pos + 1) for pos in range(0, 2400, 2)]
        ranges += [span(1, 5, 8), span(1, 7, 10)]
        rows = [("raw", 0, 0), ("raw", 0, 1), ("raw", 0, 2398),
                ("raw", 1, 7), ("raw", 1, 10), ("other", 0, 0)]
        frame = spark.createDataFrame(rows, "topic string, partition int, offset long")
        actual = {(r.topic, r.partition, r.offset)
                  for r in _filter_ranges(frame, ranges).collect()}
        assert actual == {("raw", 0, 0), ("raw", 0, 2398), ("raw", 1, 7)}
        assert {(r.topic, r.partition, r.offset) for r in frame.filter(_in_ranges(ranges[-2:])).collect()} == {
            ("raw", 1, 7),
        }
    finally:
        spark.stop()
