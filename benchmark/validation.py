"""Compare evidence from published windows. Unknown expectations always block PASS."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from math import isclose
import json

from scripts.fixture_inputs import digest

COUNTS = ("request_count", "pickup_trip_count", "dropoff_request_count",
          "completed_trip_count", "shared_trip_count")
META = {"workload", "recommended_speed"}
SPIKE = {"alerts_from_s1.spike_" + k for k in
         ("count", "bucket_start", "previous_count", "reference_count", "current_count", "ratio", "reason", "opening_ewma")}
SPIKE.update("alerts_from_s1.zone_230_spike." + k for k in
             ("count", "bucket_start", "previous_count", "reference_count", "current_count", "ratio", "reason", "opening_ewma"))
NY = timezone(timedelta(hours=-5))  # All nine fixtures are in January 2025.
STEP = timedelta(minutes=15)


def flatten(obj, prefix=""):
    for key, value in obj.items():
        name = prefix + key
        if isinstance(value, dict) and value:
            yield from flatten(value, name + ".")
        else:
            yield name, value


def local(value):
    return datetime.fromisoformat(value).astimezone(NY)


def bucket(value):
    dt = local(value)
    return dt.replace(minute=dt.minute // 15 * 15, second=0, microsecond=0).isoformat()


def zone(window, number):
    return next((r for r in window.get("rows", []) if r["zone_id"] == number), {})


def validate(expected, actual, *, skip_spike=False):
    exp = dict(flatten(expected))
    checks = []
    used = set()
    case = expected["case"]
    windows = sorted(actual.get("windows", []), key=lambda w: local(w["window_start"]))
    first = windows[0] if windows else {}
    admissions = actual.get("admissions")
    alerts = [a for a in actual.get("alerts", []) if a.get("alert_type") == "baseline_crossing"
              and a.get("zone_id") == 161 and (not first or local(a["window_start"]) == local(first["window_start"]))]
    baseline = {b["baseline_type"]: b for b in actual.get("baseline", [])
                if b["zone_id"] == 161 and b["slot_15m"] == 32}
    base = baseline.get("all_days", {})

    def check(key, value, source="actual.json", *, present=True):
        if key not in exp:
            return
        used.add(key)
        target = exp[key]
        if not present or (value is None and target is not None) or (isinstance(value, list) and None in value):
            state = "INCOMPLETE"
        else:
            ok = isclose(float(value), target, abs_tol=1e-8) if isinstance(target, float) else value == target
            state = "PASS" if ok else "FAIL"
        checks.append(dict(field=key, expected=target, actual=value, source=source, status=state))

    if not skip_spike and case in ("case-01", "case-02"):
        spike_zone = 161 if case == "case-01" else 230
        prefix = "alerts_from_s1.spike_" if case == "case-01" else "alerts_from_s1.zone_230_spike."
        spikes = [row for row in actual.get("alerts", []) if row.get("alert_type") == "demand_spike"]
        zone_spikes = [row for row in spikes if row.get("zone_id") == spike_zone]
        check(prefix + "count", len(spikes if case == "case-01" else zone_spikes),
              "S1 alerts", present="alerts" in actual)
        spike = next((row for row in zone_spikes if row.get("current_interval_start")
                      and local(row["current_interval_start"]).isoformat() == exp.get(prefix + "bucket_start")), {})
        at = spike.get("current_interval_start")
        check(prefix + "bucket_start", local(at).isoformat() if at else None, "S1 alerts")
        for key in ("previous_count", "reference_count", "current_count", "ratio", "reason", "opening_ewma"):
            check(prefix + key, spike.get(key), "S1 alerts", present=key in spike)

    def counts(prefix, row, label, metrics=COUNTS):
        for key in metrics:
            for side in ("batch", "stream"):
                check(prefix + "." + key, row.get(side + "_" + key), label + "/" + side)

    check("case", actual.get("case"))
    check("total_events", actual.get("total_events"))
    check("total_raw_lines", actual.get("total_events"))
    check("windows_count", len(windows) if "windows" in actual else None)
    check("reconciliation_status", first.get("reconciliation_status"))
    for i, win in enumerate(windows or [{}]):
        check("reconciliation_status_all_windows", win.get("reconciliation_status"), f"windows[{i}]")
    for key in ("window", "range"):
        check(key + ".start", local(first["window_start"]).isoformat() if windows else None)
        check(key + ".end", (local(windows[-1]["window_start"]) + STEP).isoformat() if windows else None)

    if case in ("case-01", "case-03"):
        for z in ([161] if case == "case-01" else [161,162,163]):
            counts(f"window_counts_zone_{z}", zone(first,z), str(z))
    if case == "case-01":
        for k in ("zone_id", "slot_15m", "reference_windows"):
            check("baseline." + k, base.get(k))
        for typ in ("all_days", "same_weekday"):
            check("baseline." + typ + "_value", baseline.get(typ, {}).get("baseline_value"))
        check("alerts_from_s1.baseline_crossing_count", len(alerts) if "alerts" in actual else None)
        check("alerts_from_s1.baseline_triggered_at_request_count", alerts[0]["request_count"] if alerts else None)
        for key in ("matched_pairs", "unmatched_due_to_radius_gt_500m"):
            check("h3_matching." + key, actual.get("h3_matching", {}).get(key), "H3 isolated replay")
        check("serving_60m_zone_161_pickups", actual.get("serving", {}).get("pickups"))
        check("next_window_0815_zone_161_requests", next((r["request_count"] for r in actual.get("requests", [])
              if local(r["window_start"]) == datetime(2025,1,20,8,15,tzinfo=NY)), None))
    elif case == "case-02":
        decisions = Counter(r["decision"] if r["decision"] == "accepted" else r["reason"]
                            for r in admissions or [])
        for key in ("accepted","duplicate_event_id","malformed_event","late_after_final"):
            check("admission_decisions."+key, decisions[key] if admissions is not None else None)
        for z in (161,230,236):
            counts(f"window_counts_by_zone.{z}", zone(first,z), str(z))
        counts("global_counts", first.get("global",{}), "global")
        check("wrong_member_dropoffs", actual.get("wrong_member_dropoffs"))
    elif case == "case-03":
        check("baseline_zone_161_all_days", base.get("baseline_value"))
        check("baseline_crossing_expected", bool(alerts) if "alerts" in actual else None)
    elif case == "case-04":
        counts("global_window_counts", first.get("global",{}), "global")
        for z in range(161,171):
            counts("per_zone_counts_161_to_170", zone(first,z), str(z))
    elif case == "case-05":
        for side in ("batch","stream"):
            check("zone_161_requests_by_window", [zone(w,161).get(side+"_request_count")
                  for w in windows] if windows else None, side)
        gradients = [float(g["gradient"]) for g in actual.get("gradients", [])
                     if local(g["cutoff"]) == datetime(2025,1,20,9,tzinfo=NY) and g["gradient"] is not None]
        check("batch2_k4_gradient_zone_161_at_0900", gradients or None)
        key = "serving_60m_eviction_verified_after"
        if key in exp:
            threshold = local(exp[key])
            samples = [s for s in actual.get("samples", []) if s["n"]]
            before = any(local(s["oldest"]) <= threshold - timedelta(minutes=61) for s in samples)
            after = [s for s in samples if local(s["at"]) > threshold and local(s["newest"]) >= threshold]
            ok = [s for s in after if local(s["oldest"]) >= local(s["at"]).replace(second=0,microsecond=0)
                  - timedelta(minutes=61)]
            used.add(key)
            sample = ok[0] if ok else after[-1] if after else None
            state = "INCOMPLETE" if not before or not after else "PASS" if ok else "FAIL"
            checks.append(dict(field=key, expected=exp[key], actual=sample,
                               source="serving.jsonl / oldest minute within 61m", status=state))
    elif case == "case-06":
        for i, w in enumerate(windows or [{}]):
            for z in range(161,177):
                key = "hot_zone_161_per_window" if z == 161 else "cold_zones_162_176_per_window_each"
                counts(key, zone(w,z), f"windows[{i}]/{z}", ("request_count","pickup_trip_count","completed_trip_count"))
    elif case == "case-07":
        reasons = sorted({r["reason"] for r in admissions or [] if r["decision"] == "quarantined"})
        key = "quarantined_reasons_expected"
        if key in exp:
            exp[key] = sorted(exp[key])
        check(key, reasons if admissions is not None else None)
        check("duplicate_events_expected", sum(r["decision"] == "duplicate" for r in admissions)
              if admissions is not None else None)
        for z in (161,162):
            counts(f"accepted_window_counts_zone_{z}", zone(first,z), str(z))
        check("watermark_not_poisoned_r3_accepted", any(r["event_id"] == "c07-r3-after-p04"
              and r["decision"] == "accepted" for r in admissions) if admissions is not None else None)
    elif case == "case-08":
        trip = next((t for t in actual.get("trips", []) if t["trip_id"] == "t-cross-mid"), {})
        check("cross_midnight_trip.trip_id", trip.get("trip_id"))
        check("cross_midnight_trip.pickup_window", bucket(trip["event_time"]) if trip else None)
        check("cross_midnight_trip.completed_window", bucket(trip["completed_at"]) if trip else None)
        check("cross_midnight_trip.completed_zone_id", trip.get("primary_zone_id"))
        for minute in (0,15):
            cutoff = datetime(2025,1,21,0,minute,tzinfo=NY)
            status = next((d["previous_day"] for d in actual.get("batch_quality", [])
                           if local(d["cutoff"]) == cutoff), None)
            check(f"batch3_previous_day_expected.at_00{minute:02}", status, "Batch 3 quality")
    elif case == "case-09":
        for i in range(expected.get("windows_count", len(windows))):
            w = windows[i] if i < len(windows) else {}
            counts(f"global_by_window.w{i}", w.get("global", {}), f"windows[{i}]/global")
            counts(f"hot_zone_161_by_window.w{i}", zone(w, 161), f"windows[{i}]/161")
    for k in sorted(exp.keys() - used):
        state = "METADATA" if k in META else "SKIPPED" if skip_spike and k in SPIKE else "UNSUPPORTED"
        checks.append(dict(field=k, expected=exp[k], actual=None, status=state,
                           source="Spike 15s excluded" if state == "SKIPPED" else "expected.json"))
    return checks


def grading(checks):
    states = {c["status"] for c in checks}
    if "FAIL" in states:
        return "FAIL"
    if states & {"INCOMPLETE","UNSUPPORTED"} or "PASS" not in states:
        return "INCOMPLETE"
    return "PASS"


def evaluate(directory, expected_path, config, *, skip_spike=False):
    path = directory / "actual.json"
    actual = json.loads(path.read_text(encoding="utf8")) if path.exists() else {}
    if not expected_path.is_file():
        return dict(correctness="INCOMPLETE", input_integrity="INCOMPLETE", checks=[], inputs=[])
    expected = json.loads(expected_path.read_text(encoding="utf8"))
    checks = validate(expected, actual, skip_spike=skip_spike)
    inputs = []
    def verify(name, want, got):
        inputs.append(dict(field=name, expected=want, actual=got, source="fixture inputs",
                           status="INCOMPLETE" if got is None else "PASS" if want == got else "FAIL"))
    if not config or "datasets" not in config:
        return dict(correctness=grading(checks), input_integrity="INCOMPLETE", checks=checks, inputs=[])
    verify("fixture", expected_path.parent.name, actual.get("case"))
    verify("replay_id", config["replay"]["replay_id"], actual.get("replay_id"))
    for name in ("events.jsonl","history.json","taxi_zone_lookup.csv","late_after_final.jsonl"):
        file = expected_path.parent / name
        if name == "late_after_final.jsonl" and expected["case"] != "case-02":
            continue
        verify(name, digest(file) if file.exists() else "missing", actual.get("inputs",{}).get(name))
        if file.exists() and name.endswith(".jsonl"):
            count = sum(bool(s.strip()) for s in file.read_text(encoding="utf8").splitlines())
            verify(name+".acks", count, actual.get("total_events") if name == "events.jsonl"
                   else (actual.get("late_sent") or {}).get("count"))
    bounds = config["datasets"]["replay"]
    start, end = local(bounds["range_start"]), local(bounds["range_end"])
    verify("window_starts", [(start + i*STEP).isoformat() for i in range((end-start)//STEP)],
           sorted(local(w["window_start"]).isoformat() for w in actual["windows"]) if "windows" in actual else None)
    mandatory = {c["field"] for c in checks if c["status"] not in ("METADATA","SKIPPED")}
    missing = {c["field"] for c in checks if c["status"] in ("INCOMPLETE","UNSUPPORTED")}
    coverage = dict(required=len(mandatory), checked=len(mandatory-missing), missing=sorted(missing),
                    skipped=sorted({c["field"] for c in checks if c["status"]=="SKIPPED"}),
                    percent=round(100*len(mandatory-missing)/len(mandatory),2) if mandatory else None)
    return dict(correctness=grading(checks), input_integrity=grading(inputs), checks=checks, inputs=inputs,
                coverage=coverage)
