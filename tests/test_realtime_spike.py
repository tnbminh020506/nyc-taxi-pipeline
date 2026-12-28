from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from benchmark.validation import validate
from nyc_taxi_pipeline.pipeline.stream import spike_finalizer as spike


def test_clock_opens_and_closes_one_episode_during_silence(monkeypatch):
    start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
    opened_at = start + timedelta(minutes=1)
    state = {}
    stored_counts = [
        {"zone_id": 230, "start_at": start + index * spike.STEP, "requests": count}
        for index, count in enumerate((1, 2, 2, 3, 6))
    ]

    @contextmanager
    def locked(_):
        yield None

    def select(kind, _query, _args, *, conn=None):
        return [{"item_key": key, "payload": value} for (group, key), value in state.items() if group == kind]

    def put(kind, entries, *, conn=None, replace=False):
        for key, payload, _, _ in entries:
            state[kind, key] = payload.copy()

    def execute(_conn, query, args):
        if "kind='spike_open'" in query:
            state.pop(("spike_open", args[1]), None)
        elif "kind='spike_pending'" in query:
            for key in args[1]:
                state.pop(("spike_pending", key), None)

    monkeypatch.setattr(spike, "rows", lambda _, query, args: [
        row for row in stored_counts if args[2] <= row["start_at"] < args[3]
    ])
    monkeypatch.setattr(spike, "execute", execute)
    store = SimpleNamespace(
        scope_id="scope", replay_id="replay", locked=locked, select=select, put=put,
        get=lambda kind, key, **kwargs: state.get((kind, key)),
    )
    config = {"hyperparameters": {"spike_k": 2, "spike_m": 5}}

    spike.finalize_spikes(store, config, start, opened_at)
    assert not select("alert", "", ())
    spike.finalize_spikes(store, config, start, opened_at + spike.STEP)
    published = []
    spike.publish_pending_spikes(store, published.extend)
    assert len(published) == 1
    assert published[0]["reference_count"] == 2
    assert published[0]["opening_ewma"] == 4

    written = []
    monkeypatch.setattr("psycopg2.extras.execute_values", lambda _, sql, values, **kwargs: written.extend(values))
    class Connection:
        @contextmanager
        def cursor(self):
            yield None
    spike.record_spike_counts(Connection(), store, {(230, opened_at): 1, (231, opened_at + spike.STEP): 1})
    assert [row[2] for row in written] == [231]

    spike.finalize_spikes(store, config, start, opened_at + 5 * spike.STEP)
    spike.publish_pending_spikes(store, published.extend)
    assert len(published) == 1
    episode = state["alert", published[0]["alert_id"]]
    assert episode["status"] == "closed"
    assert episode["current_count"] == 6
    assert episode["ewma"] == 0.25


def test_spike_grading_distinguishes_null_ratio_from_missing_evidence():
    expected = {
        "case": "case-02",
        "alerts_from_s1": {"zone_230_spike": {
            "count": 1, "bucket_start": "2025-01-20T08:03:15-05:00", "ratio": None,
        }},
    }
    alert = {
        "alert_type": "demand_spike", "zone_id": 230,
        "current_interval_start": "2025-01-20T13:03:15+00:00", "ratio": None,
    }

    def grade(alerts):
        result = validate(expected, {"case": "case-02", "alerts": alerts})
        return {row["field"].rsplit(".", 1)[-1]: row["status"] for row in result}

    assert grade([alert])["ratio"] == "PASS"
    assert grade([alert, alert])["count"] == "FAIL"
    del alert["ratio"]
    assert grade([alert])["ratio"] == "INCOMPLETE"
