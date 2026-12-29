import pytest

from nyc_taxi_pipeline.pipeline.batch.archive_input import _contiguous_offset_quality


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
