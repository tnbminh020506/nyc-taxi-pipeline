import json
from types import SimpleNamespace

import pytest
from kafka.structs import TopicPartition

from nyc_taxi_pipeline.ingestion.event_archive import archive_poll


class FakeStore:
    def __init__(self, fail_on_put=False):
        self.files = {}
        self.fail_on_put = fail_on_put

    def put(self, local_path, uri):
        if self.fail_on_put:
            raise OSError("boom")
        self.files[uri] = open(local_path, "rb").read()
        return {"uri": uri, "size": len(self.files[uri])}

    def put_bytes(self, uri, data):
        if self.fail_on_put:
            raise OSError("boom")
        self.files[uri] = data
        return {"uri": uri, "size": len(data)}


class FakeConsumer:
    def __init__(self, polls, topic="raw"):
        self.polls = list(polls)
        self.topic = topic
        self.commits = []
        self.seeks = []
        self.calls = 0

    def poll(self, timeout_ms=1000, max_records=500):
        self.calls += 1
        if not self.polls:
            return {}
        return self.polls.pop(0)

    def commit(self, offsets):
        self.commits.append(offsets)

    def assignment(self):
        return {TopicPartition(self.topic, 0), TopicPartition(self.topic, 1)}

    def seek(self, partition, offset):
        self.seeks.append((partition, offset))


def _record(topic, partition, offset):
    payload = json.dumps({"scope_id": "s", "replay_id": "r", "event_id": f"{partition}-{offset}",
                          "event_at": "2025-01-20T13:00:00+00:00"}).encode()
    return SimpleNamespace(topic=topic, partition=partition, offset=offset, timestamp=1737378000000,
                           key=None, headers=[], value=payload)


def test_archive_poll_default_flushes_single_poll():
    tp0 = TopicPartition("raw", 0)
    consumer = FakeConsumer([
        {tp0: [_record("raw", 0, 0), _record("raw", 0, 1)]},
        {tp0: [_record("raw", 0, 2)]},
    ])
    store = FakeStore()
    receipts = archive_poll(consumer, store, "hdfs://root")
    assert consumer.calls == 1
    assert [r["row_count"] for r in receipts] == [2]
    assert consumer.commits[0][tp0].offset == 2


def test_archive_poll_batches_multiple_polls_until_limit():
    tp0 = TopicPartition("raw", 0)
    tp1 = TopicPartition("raw", 1)
    consumer = FakeConsumer([
        {tp0: [_record("raw", 0, 0), _record("raw", 0, 1)]},
        {tp1: [_record("raw", 1, 0)]},
        {tp0: [_record("raw", 0, 2)]},
    ])
    store = FakeStore()
    receipts = archive_poll(consumer, store, "hdfs://root", max_records=4, flush_interval_seconds=5.0)
    assert consumer.calls == 3
    by_part = {r["partition"]: r["row_count"] for r in receipts}
    assert by_part == {0: 3, 1: 1}
    assert consumer.commits[0][tp0].offset == 3
    assert consumer.commits[0][tp1].offset == 1


def test_archive_poll_batches_until_flush_interval_expires():
    tp0 = TopicPartition("raw", 0)
    consumer = FakeConsumer([
        {tp0: [_record("raw", 0, 0)]},
        {},
        {tp0: [_record("raw", 0, 1)]},
    ])
    store = FakeStore()
    receipts = archive_poll(consumer, store, "hdfs://root", max_records=50, flush_interval_seconds=0.05)
    assert [r["row_count"] for r in receipts] == [2]
    assert consumer.commits[0][tp0].offset == 2


def test_archive_poll_failure_rewinds_to_first_buffered_offset():
    tp0 = TopicPartition("raw", 0)
    consumer = FakeConsumer([
        {tp0: [_record("raw", 0, 5)]},
        {tp0: [_record("raw", 0, 6)]},
    ])
    store = FakeStore(fail_on_put=True)
    with pytest.raises(OSError, match="boom"):
        archive_poll(consumer, store, "hdfs://root", max_records=2, flush_interval_seconds=5.0)
    assert consumer.commits == []
    assert consumer.seeks == [(tp0, 5)]
