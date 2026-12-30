"""Durable Batch-only index of normalized events by source offset, time and trip."""
from __future__ import annotations

from bisect import bisect_right
import gzip
import json
import sqlite3
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlparse
from urllib.request import url2pathname

from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import archive_input as A, common as C
from .. import normalization as P
from ..stream import router as R
from ...shared import events as E


def intervals(spans):
    """Union half-open intervals, retaining gaps."""
    merged = []
    for lo, hi in sorted(spans):
        if merged and lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return merged


def difference(required, covered):
    for lo, hi in intervals(required):
        for left, right in covered:
            if right <= lo:
                continue
            if left >= hi:
                break
            if lo < left:
                yield lo, left
            lo = max(lo, right)
            if lo >= hi:
                break
        if lo < hi:
            yield lo, hi


def _source(receipt):
    return sha256(json.dumps([receipt["hdfs_path"], receipt.get("sha256")]).encode()).hexdigest()


def _range(topic, partition, lo, hi):
    return dict(topic=topic, partition=partition, offset_start=lo, offset_end=hi)


_SCHEMA = """
CREATE TABLE IF NOT EXISTS files (id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS ledger (
    origin TEXT, topic TEXT, part INTEGER, pos INTEGER, body TEXT,
    PRIMARY KEY (origin, topic, part, pos, body)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS ledger_range ON ledger(topic, part, pos);
CREATE TABLE IF NOT EXISTS spans (
    origin TEXT, lo INTEGER, hi INTEGER, PRIMARY KEY(origin, lo, hi)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS event (
    origin TEXT, topic TEXT, part INTEGER, pos INTEGER, kind TEXT, at INTEGER,
    eid TEXT, business TEXT, trip TEXT, body TEXT,
    PRIMARY KEY(origin, topic, part, pos)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS event_time ON event(at);
CREATE INDEX IF NOT EXISTS event_trip ON event(trip);
CREATE INDEX IF NOT EXISTS event_identity ON event(kind, eid, topic, part, pos);
CREATE INDEX IF NOT EXISTS event_business ON event(kind, business, topic, part, pos);
CREATE TABLE IF NOT EXISTS late AS SELECT * FROM event WHERE 0;
CREATE UNIQUE INDEX IF NOT EXISTS late_offset ON late(origin, topic, part, pos);
CREATE INDEX IF NOT EXISTS late_time ON late(at);
CREATE INDEX IF NOT EXISTS late_trip ON late(trip);
"""


class UnsupportedManifest(ValueError):
    """The normal full-snapshot reader is required to validate overlapping receipts."""


@dataclass
class WindowEventsInput:
    """Normalized events loaded directly from SQLite for single-window Batch V3 counts."""

    events: dict
    covered_window_epochs: list
    input_snapshot_id: str
    scope_id: str
    replay_id: str
    cutoff: object
    admission_policy_version: str
    coverage: dict
    archive_offset_ranges: object
    quality: dict

    def release(self) -> None:
        pass


class OffsetIndex:
    def __init__(self, directory, cache):
        self.directory = Path(directory)
        self.cache = cache

    def _database(self, snapshot):
        scope = [snapshot.scope_id, snapshot.replay_id, snapshot.admission_policy_version]
        key = sha256(json.dumps(scope).encode()).hexdigest()[:32]
        self.directory.mkdir(parents=True, exist_ok=True)
        return sqlite3.connect(self.directory / f"archive-v2-{key}.sqlite3", timeout=120)

    @staticmethod
    def _plan(conn, snapshot):
        grouped = defaultdict(list)
        for span in snapshot.archive_offset_ranges:
            grouped[span["topic"], span["partition"]].append((span["offset_start"], span["offset_end"]))
        source_ranges = defaultdict(list)
        pending = []
        selected = []
        seen = set()
        for receipt in snapshot.receipts:
            if receipt["kind"] != A.KIND_EVENTS:
                continue
            source = _source(receipt)
            if source in seen:
                continue
            seen.add(source)
            topic, partition = receipt["topic"], receipt["partition"]
            for start, end in intervals(grouped[topic, partition]):
                lo, hi = max(start, receipt["offset_start"]), min(end, receipt["offset_end"])
                if lo < hi:
                    selected.append((source, topic, partition, lo, hi))
                    source_ranges[topic, partition].append((lo, hi))
                    covered = intervals(conn.execute("SELECT lo, hi FROM spans WHERE origin=?", (source,)))
                    pending.extend((receipt, source, _range(topic, partition, left, right))
                                   for left, right in difference([(lo, hi)], covered))
        for key, requested in grouped.items():
            actual = source_ranges[key]
            merged = intervals(actual)
            if list(difference(requested, merged)):
                raise ValueError(f"Batch snapshot has missing archive offsets in {key}")
            if sum(hi - lo for lo, hi in actual) != sum(hi - lo for lo, hi in merged):
                raise UnsupportedManifest(f"Overlapping raw archive receipts for {key}")
        return selected, pending

    def _load_ledger(self, conn, spark, snapshot):
        receipts = {_source(r): r for r in snapshot.receipts if r["kind"] == A.KIND_ADMISSION}
        conn.execute("CREATE TEMP TABLE ledger_file (origin TEXT PRIMARY KEY)")
        conn.executemany("INSERT INTO ledger_file VALUES (?)", ((key,) for key in receipts))
        missing = [(key, r) for key, r in receipts.items()
                   if not conn.execute("SELECT 1 FROM files WHERE id=?", (key,)).fetchone()]
        if not missing:
            return 0
        from dataclasses import replace
        localized = self.cache.localize(spark, replace(snapshot, receipts=tuple(r for _, r in missing)), verify=True)
        size = 0
        for (key, _), pointer in zip(missing, localized.receipts):
            path = url2pathname(urlparse(pointer["hdfs_path"]).path)
            size += Path(path).stat().st_size
            opener = gzip.open if path.endswith(".gz") else open
            with opener(path, "rt", encoding="utf-8") as handle:
                conn.executemany("INSERT OR IGNORE INTO ledger VALUES (?,?,?,?,?)",
                                 (self._decision(key, json.loads(line), snapshot) for line in handle))
            conn.execute("INSERT INTO files VALUES (?)", (key,))
        return size

    @staticmethod
    def _decision(source, entry, snapshot):
        if (entry.get("policy_version") != snapshot.admission_policy_version
                or entry.get("decision") not in A.DECISIONS
                or not isinstance(entry.get("topic"), str)
                or type(entry.get("partition")) is not int or type(entry.get("offset")) is not int):
            raise ValueError("Invalid decision in Batch snapshot ledger")
        body = json.dumps({key: entry.get(key) for key in A.ADMISSION_SCHEMA.fieldNames()}, sort_keys=True)
        return source, entry["topic"], entry["partition"], entry["offset"], body

    def _normalize(self, conn, spark, snapshot, pending, directory):
        """Read just the uncovered offsets, joining decisions before indexing accepted rows."""
        from dataclasses import replace
        ledger_bytes = self._load_ledger(conn, spark, snapshot)
        spans = [span for _, _, span in pending]
        receipts = tuple({source: receipt for receipt, source, _ in pending}.values())
        delta = self.cache.localize(
            spark, replace(snapshot, receipts=receipts, archive_offset_ranges=tuple(spans)), verify=True)
        event_bytes = sum(Path(url2pathname(urlparse(path).path)).stat().st_size for path in delta.paths(A.KIND_EVENTS))
        conn.execute("CREATE TEMP TABLE delta (origin TEXT, topic TEXT, part INTEGER, lo INTEGER, hi INTEGER)")
        conn.executemany("INSERT INTO delta VALUES (?,?,?,?,?)", (
            (source, span["topic"], span["partition"], span["offset_start"], span["offset_end"])
            for _, source, span in pending
        ))
        decision_path = Path(directory, "admission.json")
        offset_count = 0
        with decision_path.open("w", encoding="utf-8") as handle:
            for topic, part, pos, body, last in conn.execute("""
                SELECT d.topic, d.part, d.pos, min(d.body), max(d.body)
                FROM delta r JOIN ledger d ON d.topic=r.topic AND d.part=r.part AND d.pos>=r.lo AND d.pos<r.hi
                JOIN ledger_file f ON f.origin=d.origin GROUP BY d.topic, d.part, d.pos
            """):
                if body != last:
                    raise ValueError(f"Conflicting Admission decisions at {(topic, part, pos)}")
                handle.write(body + "\n")
                offset_count += 1
        expected = sum(s["offset_end"] - s["offset_start"] for s in spans)
        if offset_count != expected:
            raise ValueError(f"Admission has {offset_count} decisions for {expected} new Batch offsets")
        temporary = []
        try:
            raw = A._filter_ranges(A._read_lines(spark, delta.paths(A.KIND_EVENTS), A.RAW_SCHEMA), spans)
            records, _ = A._unique_offsets(raw, delta, temporary, prefiltered=True)
            ledger = A._read_lines(spark, [decision_path.as_uri()], A.ADMISSION_SCHEMA)
            # Admission is joined on the raw columns, so carry the immutable decision into the normalized row.
            parsed = R.prepare_events(
                records.join(ledger.select(*A._OFFSET_KEY, "decision", "reason"), list(A._OFFSET_KEY)),
                snapshot.replay_id, passthrough=("decision", "reason"),
            )
            valid = ~F.col("is_other_replay") & F.col(P.REJECT_REASON).isNull()
            accepted = F.col("decision") == A.ACCEPTED
            late = (F.col("decision") == A.QUARANTINED) & F.col("reason").isin("late", "late_after_final")
            eligible = parsed.filter((accepted | late) & valid)
            payload_columns = sorted(set(R.REQUEST_COLUMNS + R.PICKUP_COLUMNS + R.DROPOFF_COLUMNS))
            payload = F.to_json(F.struct(*payload_columns), {"ignoreNullFields": "false", "timeZone": "UTC",
                                                            "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"})
            business = F.to_json(F.struct(
                F.when(F.col("event_type") != E.RIDE_REQUESTED, F.col("trip_id")).alias("trip"),
                F.when(F.col("event_type") != E.PICKUP_COMPLETED, F.col("request_id")).alias("request"),
            ), {"ignoreNullFields": "false"})
            sources = defaultdict(list)
            for _, source, span in pending:
                sources[span["topic"], span["partition"]].append((span["offset_start"], span["offset_end"], source))
            for items in sources.values():
                items.sort()
            source_starts = {key: [lo for lo, _, _ in items] for key, items in sources.items()}
            records = eligible.select(
                *A._KAFKA_KEY, "event_type", F.unix_timestamp("event_time"), "event_id",
                business, "trip_id", payload, "decision", "scope_id")
            buffered = {"event": [], "late": []}
            for topic, part, pos, kind, at, eid, key, trip, body, decision, scope in records.coalesce(1).toLocalIterator():
                if scope != snapshot.scope_id:
                    if decision == A.ACCEPTED:
                        raise ValueError("Accepted Batch event belongs to another scope")
                    continue
                spans_for_key = sources[topic, part]
                idx = bisect_right(source_starts[topic, part], pos) - 1
                if idx < 0 or not (spans_for_key[idx][0] <= pos < spans_for_key[idx][1]):
                    raise ValueError(f"Offset {(topic, part, pos)} outside pending Batch spans")
                origin = spans_for_key[idx][2]
                table = "event" if decision == A.ACCEPTED else "late"
                buffered[table].append((origin, topic, part, pos, kind, at, eid, key, trip, body))
                if len(buffered[table]) >= 1000:
                    conn.executemany(f"INSERT INTO {table} VALUES (?,?,?,?,?,?,?,?,?,?)", buffered[table])
                    buffered[table].clear()
            for table, values in buffered.items():
                conn.executemany(f"INSERT INTO {table} VALUES (?,?,?,?,?,?,?,?,?,?)", values)
        finally:
            for frame in temporary:
                frame.unpersist()
        conn.executemany("INSERT INTO spans VALUES (?,?,?)",
                         ((source, s["offset_start"], s["offset_end"]) for _, source, s in pending))
        return expected, event_bytes, ledger_bytes

    @staticmethod
    def _select_snapshot(conn, selected, approved=()):
        conn.execute("CREATE TEMP TABLE bounds (origin TEXT, topic TEXT, part INTEGER, lo INTEGER, hi INTEGER)")
        conn.executemany("INSERT INTO bounds VALUES (?,?,?,?,?)", selected)
        conn.execute("CREATE TEMP TABLE approved(origin TEXT, topic TEXT, part INT, pos INT, PRIMARY KEY(origin,topic,part,pos))")
        conn.executemany("INSERT INTO approved VALUES (?,?,?,?)", approved)
        conn.execute("CREATE TEMP VIEW selected_event AS SELECT * FROM event" + (
            " UNION ALL SELECT l.* FROM approved JOIN late l USING(origin,topic,part,pos)" if approved else ""
        ))
        # Business-key comparison must only consider candidates surviving the event-id comparison.
        conn.executescript("""
            CREATE INDEX bounds_origin ON bounds(origin, lo, hi);
            CREATE TEMP VIEW visible AS
                SELECT e.* FROM selected_event e WHERE EXISTS (
                    SELECT 1 FROM bounds b WHERE (b.origin,b.topic,b.part)=(e.origin,e.topic,e.part)
                    AND e.pos>=b.lo AND e.pos<b.hi
                );
            CREATE TEMP VIEW unique_event AS
                SELECT e.* FROM visible e WHERE NOT EXISTS (
                    SELECT 1 FROM visible a WHERE (a.kind,a.eid)=(e.kind,e.eid)
                    AND (a.topic,a.part,a.pos)<(e.topic,e.part,e.pos)
                );
            CREATE TEMP VIEW canonical AS
                SELECT e.* FROM unique_event e WHERE NOT EXISTS (
                    SELECT 1 FROM unique_event a WHERE (a.kind,a.business)=(e.kind,e.business)
                    AND (a.topic,a.part,a.pos)<(e.topic,e.part,e.pos)
                );
        """)

    def correction_plan(self, spark, snapshot, first, end):
        """Review quarantined rows against the final immutable input and return an auditable plan."""
        P.ensure_business_timezone(spark)
        with closing(self._database(snapshot)) as conn, TemporaryDirectory() as directory:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(_SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            selected, pending = self._plan(conn, snapshot)
            if pending:
                self._normalize(conn, spark, snapshot, pending, directory)
            conn.commit()
            self._select_snapshot(conn, selected)
            candidates = conn.execute("""
                SELECT l.origin,l.topic,l.part,l.pos,l.kind,l.at,l.eid,l.business,l.trip,l.body
                FROM late l WHERE l.at>=? AND l.at<? AND EXISTS (
                    SELECT 1 FROM bounds b WHERE (b.origin,b.topic,b.part)=(l.origin,l.topic,l.part)
                      AND l.pos>=b.lo AND l.pos<b.hi)
                ORDER BY CASE l.kind WHEN 'ride_requested' THEN 0 WHEN 'pickup_completed' THEN 1 ELSE 2 END,
                         l.topic,l.part,l.pos
            """, (first, end))
            approved, decisions, affected = [], [], set()
            event_ids, business_keys, added_pickups = set(), set(), {}
            for origin, topic, part, pos, kind, at, eid, key, trip, body in candidates:
                offset = (origin, topic, part, pos)
                item = json.loads(body)
                reason = "approved"
                if ((kind, eid) in event_ids or (kind, key) in business_keys
                        or conn.execute("SELECT 1 FROM visible WHERE kind=? AND (eid=? OR business=?) LIMIT 1",
                                        (kind, eid, key)).fetchone()):
                    reason = "duplicate"
                elif kind == E.DROPOFF_COMPLETED:
                    pickup = added_pickups.get(trip)
                    if pickup is None:
                        known = conn.execute("SELECT body FROM canonical WHERE kind=? AND trip=? LIMIT 1",
                                             (E.PICKUP_COMPLETED, trip)).fetchone()
                        pickup = json.loads(known[0]) if known else {}
                    if item["request_id"] not in (pickup.get("request_ids") or ()):
                        reason = "no_pickup_or_wrong_member"
                    else:
                        from datetime import datetime
                        if datetime.fromisoformat(pickup["picked_up_at"]) >= (
                            datetime.fromisoformat(item["completed_at"]) + timedelta(hours=24)
                        ):
                            reason = "invalid_trip_time"
                decisions.append(dict(topic=topic, partition=part, offset=pos, event_id=eid, reason=reason))
                if reason != "approved":
                    continue
                approved.append(offset)
                event_ids.add((kind, eid))
                business_keys.add((kind, key))
                affected.add(at // 900 * 900)
                if kind == E.PICKUP_COMPLETED:
                    added_pickups[trip] = item
                if trip and kind != E.RIDE_REQUESTED:
                    for (other_at,) in conn.execute("""
                        SELECT at FROM visible WHERE trip=? AND at>=? AND at<?
                    """, (trip, first, end)):
                        affected.add(other_at // 900 * 900)
            return approved, decisions, sorted(affected)

    @staticmethod
    def _window(conn, start, end):
        return conn.execute("""
            WITH affected AS MATERIALIZED (
                SELECT DISTINCT trip FROM canonical WHERE kind=? AND at>=? AND at<?
            )
            SELECT kind,body FROM canonical WHERE at>=? AND at<?
            UNION
            SELECT kind,body FROM affected JOIN canonical USING(trip) WHERE kind IN (?,?)
        """, (E.DROPOFF_COMPLETED, start, end, start, end, E.PICKUP_COMPLETED, E.DROPOFF_COMPLETED))

    def read_window_events(self, spark, snapshot, cutoff, *, approved=()):
        """Load window events directly as Python dicts without re-entering Spark."""
        if snapshot.coverage["status"] != A.COVERAGE_CONFIRMED:
            raise UnsupportedManifest("An incremental Batch run requires confirmed Admission coverage")
        with closing(self._database(snapshot)) as conn, TemporaryDirectory() as directory:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(_SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            selected, pending = self._plan(conn, snapshot)
            if pending:
                P.ensure_business_timezone(spark)
                new_offsets, event_bytes, ledger_bytes = self._normalize(conn, spark, snapshot, pending, directory)
            else:
                new_offsets, event_bytes, ledger_bytes = 0, 0, 0
            conn.commit()
            self._select_snapshot(conn, selected, approved)
            start = int((cutoff - timedelta(minutes=15)).timestamp())
            events = {
                E.RIDE_REQUESTED: [],
                E.PICKUP_COMPLETED: [],
                E.DROPOFF_COMPLETED: [],
            }
            selected_count = 0
            for kind, body in self._window(conn, start, int(cutoff.timestamp())):
                events[kind].append(json.loads(body))
                selected_count += 1
        return WindowEventsInput(
            events=events,
            covered_window_epochs=A.covered_window_epochs(snapshot.coverage, snapshot.cutoff),
            input_snapshot_id=snapshot.input_snapshot_id,
            scope_id=snapshot.scope_id,
            replay_id=snapshot.replay_id,
            cutoff=snapshot.cutoff,
            admission_policy_version=snapshot.admission_policy_version,
            coverage=dict(snapshot.coverage),
            archive_offset_ranges=snapshot.archive_offset_ranges,
            quality={
                "mode": "indexed_offsets", "offsets_new": new_offsets,
                "delta_ranges": [r for _, _, r in pending], "events_selected": selected_count,
                "raw_event_input_bytes": event_bytes, "ledger_input_bytes": ledger_bytes,
            },
        )

    def read(self, spark, snapshot, cutoff, *, approved=()):
        if snapshot.coverage["status"] != A.COVERAGE_CONFIRMED:
            raise UnsupportedManifest("An incremental Batch run requires confirmed Admission coverage")
        P.ensure_business_timezone(spark)
        with closing(self._database(snapshot)) as conn, TemporaryDirectory() as directory:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(_SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            selected, pending = self._plan(conn, snapshot)
            new_offsets, event_bytes, ledger_bytes = (
                self._normalize(conn, spark, snapshot, pending, directory) if pending else (0, 0, 0)
            )
            conn.commit()
            self._select_snapshot(conn, selected, approved)
            start = int((cutoff - timedelta(minutes=15)).timestamp())
            from contextlib import ExitStack
            paths = {kind: Path(directory, kind + ".json") for kind in
                     (E.RIDE_REQUESTED, E.PICKUP_COMPLETED, E.DROPOFF_COMPLETED)}
            selected_count = 0
            with ExitStack() as files:
                handles = {kind: files.enter_context(path.open("w", encoding="utf-8"))
                           for kind, path in paths.items()}
                for kind, body in self._window(conn, start, int(cutoff.timestamp())):
                    handles[kind].write(body + "\n")
                    selected_count += 1
            branches = []
            schema = R.prepare_events(spark.createDataFrame([], "value string"),
                                      snapshot.replay_id).schema
            try:
                for kind, columns in ((E.RIDE_REQUESTED, R.REQUEST_COLUMNS),
                                      (E.PICKUP_COMPLETED, R.PICKUP_COLUMNS), (E.DROPOFF_COMPLETED, R.DROPOFF_COLUMNS)):
                    branch_schema = T.StructType([schema[col] for col in columns])
                    frame = (spark.read.schema(branch_schema).option("mode", "FAILFAST")
                             .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX").option("timeZone", "UTC")
                             .json(paths[kind].as_uri()))
                    branches.append(frame.localCheckpoint(eager=True))
            except Exception:
                for frame in branches:
                    A._checkpoint_rdd(frame).unpersist(False)
                raise
            requests, pickups, dropoffs = branches
        return A.ArchiveInput(
            requests.withColumn(P.DEMAND_VALID, F.lit(True)), pickups, dropoffs,
            C.timestamps_table(spark, A.covered_window_epochs(snapshot.coverage, snapshot.cutoff)),
            snapshot.input_snapshot_id, snapshot.scope_id, snapshot.replay_id, snapshot.cutoff,
            snapshot.admission_policy_version, dict(snapshot.coverage), snapshot.archive_offset_ranges,
            {"mode": "indexed_offsets", "offsets_new": new_offsets, "delta_ranges": [r for _, _, r in pending],
             "events_selected": selected_count, "raw_event_input_bytes": event_bytes,
             "ledger_input_bytes": ledger_bytes},
            checkpoints=tuple(branches),
        )
