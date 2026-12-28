from datetime import datetime, timedelta, timezone

from nyc_taxi_pipeline.pipeline.stream.spike_measurement import summarize


def test_five_second_measurement_keeps_the_actual_reference_and_episode_state():
    start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
    bucket = start + timedelta(minutes=1)

    def row(zone, at, original, within_five, total, *, evaluation_delay=1):
        due = at + timedelta(seconds=15)
        return dict(zone_id=zone, bucket_start=at, total=total, at_boundary=original,
                    at_evaluation=original, at_2s=original, at_5s=within_five,
                    due_at=due, evaluated_at=due + timedelta(seconds=evaluation_delay))

    observations = [
        row(1, start + timedelta(seconds=15 * i), 2, 2, 2) for i in range(4)
    ] + [
        row(1, bucket, 5, 6, 7),
        row(2, bucket, 5, 6, 6, evaluation_delay=6),
        row(3, bucket, 5, 6, 6),
        row(4, bucket, 5, 5, 6),
        row(5, bucket, 0, 6, 6),
    ]
    episodes = [dict(alert_type="demand_spike", zone_id=3,
                     current_interval_start=(bucket - timedelta(seconds=15)).isoformat())]

    result = summarize(observations, episodes, start, 2, 5)

    assert result["requests"]["within_5s"] == 9
    assert result["requests"]["after_5s"] == 2
    assert result["decisions"] == dict(compared=3, changed_to_spike=2, unchanged=1,
                                       unknown_boundary=0, evaluated_after_deadline=1,
                                       already_in_episode=1, insufficient_reference=4)
