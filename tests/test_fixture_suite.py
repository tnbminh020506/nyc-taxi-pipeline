"""Regression tests for missing evidence, wrong-but-equal counts and suite recovery."""
import json
from datetime import datetime, timedelta

import pytest

from benchmark import run
from benchmark.validation import validate, grading
from scripts.fixture_inputs import history_windows

FIXTURES = run.ROOT / "data/fixtures"


def expected(case):
    return run.read(FIXTURES / case / "expected.json")


def check(case, actual, key):
    return [r for r in validate(expected(case), actual) if r["field"] == key]


@pytest.mark.parametrize("num", range(1,10))
def test_no_silent_skips(num):
    case = f"case-{num:02}"
    definition = expected(case)
    result = validate(definition, {})
    assert grading(result) == "INCOMPLETE"
    assert not any(r["status"] == "UNSUPPORTED" for r in result)
    definition["unknown"] = {"nested": True}
    assert any(r["status"] == "UNSUPPORTED" and r["field"] == "unknown.nested"
               for r in validate(definition,{}))


def test_fixture_pickup_modes():
    for path in FIXTURES.glob("case-*/events.jsonl"):
        for line in path.read_text(encoding="utf8").splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue  # intentional malformed admission inputs
            if event["event_type"] == "pickup_completed":
                assert event["trip_mode"] == {1:"solo", 2:"shared"}[len(event["request_ids"])], path


def test_analyze_keeps_old_report(tmp_path,monkeypatch):
    monkeypatch.setattr(run, "RESULTS", tmp_path/"results")
    run.save(tmp_path/"summary.json", dict(last_window=dict(reconciliation_status="equal"),
             restarts={},backlog={"pickups":0}))
    run.save(tmp_path/"config.yaml",dict(replay={"fixture_path":"data/fixtures/case-03"}))
    (tmp_path/"e2e_exit_code.txt").write_text("0")
    (tmp_path/"benchmark_report.md").write_text("old")
    assert run.main(["--analyze",str(tmp_path)]) == 1
    assert (tmp_path/"benchmark_report.md").read_text() == "old"
    result = run.read(next((tmp_path/"results").glob("*/benchmark_result.json")))
    assert result["groups"]["correctness"] == "INCOMPLETE"


def test_api_metrics(tmp_path):
    (tmp_path/"api.log").write_text('GET / HTTP/1.1" 504 latency_ms=215.0\n')
    assert run.rb.parse_api_metrics(tmp_path)["http_5xx"] == 1


def test_history_input():
    assert [len(v) for v in history_windows(FIXTURES/"case-01").values()] == [2,4]
    assert [len(v) for v in history_windows(FIXTURES/"case-03").values()] == [30,40]


def test_case03_complete_and_equal_but_wrong():
    exp = expected("case-03")
    rows = []
    for z in [161,162,163]:
        rows.append(dict(zone_id=z, **{s+"_"+k:v for s in ("batch","stream")
                                      for k,v in exp[f"window_counts_zone_{z}"].items()}))
    actual = dict(case="case-03", total_events=126, windows=[dict(window_start=exp["window"]["start"],
                  reconciliation_status="equal",rows=rows)],
                  baseline=[dict(zone_id=161,slot_15m=32,baseline_type="all_days",baseline_value=35)],
                  alerts=[dict(alert_type="baseline_crossing",zone_id=161,window_start=exp["window"]["start"])])
    assert grading(validate(exp,actual)) == "PASS"
    rows[0].update(stream_request_count=51,batch_request_count=51)
    assert grading(validate(exp,actual)) == "FAIL"
    rows[0].update(stream_request_count=52,batch_request_count=52)
    actual["baseline"][0]["baseline_value"] = 36
    assert grading(validate(exp,actual)) == "FAIL"
    del actual["baseline"]
    assert grading(validate(exp,actual)) == "INCOMPLETE"


def test_case01_h3():
    from scripts.fixture_evidence import matching
    events = [json.loads(s) for s in (FIXTURES/"case-01/events.jsonl").read_text().splitlines()]
    assert matching(events,"test") == expected("case-01")["h3_matching"]


def test_case02_late_and_global_alias():
    actual = dict(admissions=[dict(decision="quarantined",reason="late_after_final")],
                  windows=[dict(window_start="2025-01-20T08:00:00-05:00",
                                **{"global":dict(batch_request_count=8,stream_request_count=8)})])
    assert check("case-02",actual,"admission_decisions.late_after_final")[0]["status"] == "PASS"
    assert all(c["status"] == "FAIL" for c in check("case-02",actual,"global_counts.request_count"))


@pytest.mark.parametrize("case,key,z,n", [
    ("case-04","per_zone_counts_161_to_170.request_count",164,39),
    ("case-06","cold_zones_162_176_per_window_each.request_count",176,2),
])
def test_bad_per_zone(case,key,z,n):
    window = dict(window_start="2025-01-20T08:00:00-05:00",rows=[dict(zone_id=z,stream_request_count=n)])
    assert any(r["status"] == "FAIL" for r in check(case,dict(windows=[window]),key))


def test_case05_gradient_and_eviction():
    cutoff = datetime.fromisoformat("2025-01-20T09:00:00-05:00")
    actual = dict(gradients=[dict(cutoff=cutoff.isoformat(),gradient=n) for n in [2,2,3]])
    assert check("case-05",actual,"batch2_k4_gradient_zone_161_at_0900")[0]["status"] == "FAIL"
    key = "serving_60m_eviction_verified_after"
    assert check("case-05",actual,key)[0]["status"] == "INCOMPLETE"
    actual["samples"] = [dict(n=1,at=(cutoff+timedelta(minutes=i)).isoformat(),
                              newest=(cutoff+timedelta(minutes=i)).isoformat(),
                              oldest=(cutoff-timedelta(hours=1)).isoformat()) for i in [0,3]]
    assert check("case-05",actual,key)[0]["status"] == "FAIL"


def test_case07_extra_reason():
    reasons = expected("case-07")["quarantined_reasons_expected"] + ["unexpected"]
    actual = dict(admissions=[dict(event_id="x",decision="quarantined",reason=r) for r in reasons])
    assert check("case-07",actual,"quarantined_reasons_expected")[0]["status"] == "FAIL"
    assert check("case-07",actual,"watermark_not_poisoned_r3_accepted")[0]["status"] == "FAIL"


def test_case08_quality():
    actual = dict(batch_quality=[dict(cutoff="2025-01-21T00:00:00-05:00",previous_day="included")])
    assert check("case-08",actual,"batch3_previous_day_expected.at_0000")[0]["status"] == "FAIL"
    assert check("case-08",actual,"batch3_previous_day_expected.at_0015")[0]["status"] == "INCOMPLETE"


def test_suite_recovery(tmp_path,monkeypatch):
    monkeypatch.setattr(run,"RESULTS",tmp_path)
    monkeypatch.setattr(run,"environment",lambda:{})
    calls = []
    def execute(job,dest,compare):
        calls.append(dest.name)
        if len(calls)==1:
            raise RuntimeError("failure")
        return dict(overall_status="PASS",replay_id="mock",groups={})
    monkeypatch.setattr(run,"execute",execute)
    assert run.main(["--suite","overnight"]) == 1
    assert calls == [f"case-{n:02}" for n in range(1,10)] + ["tlc-soak"]
    folder = next(tmp_path.iterdir())
    state = run.read(folder/"suite_summary.json")
    assert state["jobs"]["tlc-soak"]["duration_minutes"] == 300
    del state["results"]["tlc-soak"]
    run.save(folder/"suite_summary.json",state)
    assert run.main(["--resume",folder.name]) == 1
    assert calls[10:] == ["tlc-soak"]
    assert run.main(["--suite","overnight","--failed-only"]) == 0
    assert calls[11:] == ["case-01"]
