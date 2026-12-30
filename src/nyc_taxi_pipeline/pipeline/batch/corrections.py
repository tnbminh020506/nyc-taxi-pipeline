"""Consolidate approved late events at end of replay and publish a versioned group."""
from datetime import datetime, timedelta, timezone

from . import archive_input, window_summary
from ...ingestion.common import stable_id
from ...ingestion.config import hdfs_root
from ...ingestion.hdfs_store import WebHDFS, publish_json
from ...warehouse.batch_repository import begin_batch_run, publish_batch_run
from ...warehouse.connection import managed_connection, transaction
from ...warehouse.replay_state import execute, rows


def _stage(spark, index, snapshot, approved, windows, first, zones, store):
    prepared = []
    for epoch in windows:
        cutoff = datetime.fromtimestamp(epoch + 900, timezone.utc)
        with transaction(store.dsn) as conn:
            parents = rows(conn, """
                SELECT b.batch_version,b.input_snapshot_id FROM batch_runs b
                WHERE b.scope_id=%s AND b.cutoff=%s AND b.replay_id=%s AND b.publication_status='published'
                ORDER BY b.published_at DESC,b.batch_version DESC LIMIT 1
            """, (store.scope_id, cutoff, store.replay_id))
        if not parents:
            raise ValueError(f"Cannot correct a window without a published parent: {cutoff}")
        parent = parents[0]
        manifest = {
            "final_input_snapshot_id": snapshot.input_snapshot_id,
            "parent_snapshot_id": parent["input_snapshot_id"],
            "parent_version": parent["batch_version"],
            "scope_id": store.scope_id, "replay_id": store.replay_id,
            "window_start": (cutoff - timedelta(minutes=15)).isoformat(), "cutoff": cutoff.isoformat(),
            "approved_offsets": [list(offset[1:]) for offset in approved], "rule_version": "batch-correction-v1",
        }
        identifier = stable_id(manifest)
        version = f"correction-{identifier}"
        sources = index.read_window_events(spark, snapshot, cutoff, approved=approved)
        try:
            result = window_summary.compute_window_counts_local(
                sources.events,
                sources.covered_window_epochs,
                scope_id=sources.scope_id,
                replay_id=sources.replay_id,
                config=window_summary.WindowCountConfig(store.scope_id, version, cutoff, first, only_latest=True),
                zones=zones,
            )
            try:
                counts = [{**r, "coverage_status": r["coverage"]} for r in window_summary.staging_rows(result)]
                prepared.append((manifest, identifier, version, counts, result.global_counts))
            finally:
                result.release()
        finally:
            sources.release()
    return prepared


def _publish(conn, store, snapshot, prepared, request_id, request):
    for manifest, identifier, version, counts, totals, uri in prepared:
        scope, cutoff, parent = store.scope_id, manifest["cutoff"], manifest["parent_version"]
        current = rows(conn, """
            SELECT batch_version FROM batch_runs
            WHERE scope_id=%s AND cutoff=%s AND replay_id=%s AND publication_status='published'
            ORDER BY published_at DESC,batch_version DESC LIMIT 1
        """, (scope, cutoff, store.replay_id))
        if not current or current[0]["batch_version"] != parent:
            raise RuntimeError("Current window version changed while computing correction")
        begin_batch_run(conn, scope_id=scope, batch_version=version, replay_id=store.replay_id,
                        input_snapshot_id=identifier, cutoff=cutoff, archive_offset_ranges=snapshot.archive_offset_ranges,
                        admission_policy_version=snapshot.admission_policy_version, coverage=snapshot.coverage)
        execute(conn, """
            UPDATE batch_runs SET b1_status='insufficient_data',b2_status='insufficient_data',b3_status='insufficient_data'
            WHERE scope_id=%s AND batch_version=%s
        """, (scope, version))
        publish_batch_run(
            conn, scope_id=scope, batch_version=version, global_counts=totals,
            window_counts=[{**row, "replay_id": store.replay_id, "coverage": {},
                            "coverage_status": row.get("coverage_status", row["coverage"])}
                           for row in counts],
        )
        execute(conn, """
            INSERT INTO batch_corrections(scope_id,cutoff,batch_version,parent_version,snapshot_uri)
            VALUES (%s,%s,%s,%s,%s)
        """, (scope, cutoff, version, parent, uri))
        execute(conn, """
            INSERT INTO batch_daily_work(scope_id,business_date)
            VALUES (%s,((%s::timestamptz - interval '15 minutes') AT TIME ZONE 'America/New_York')::date)
            ON CONFLICT(scope_id,business_date) DO UPDATE SET requested_at=clock_timestamp()
        """, (scope, cutoff))
    store.put("batch_correction_request", [(request_id, {**request, "status": "published",
              "versions": [row[2] for row in prepared]}, None, None)], conn=conn, replace=True)


def process(spark, config, store, index, zones, request_id, request):
    """Use a connection-scoped lock while staging. Publish all affected windows in one transaction."""
    with managed_connection(store.dsn) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))",
                           (f"batch-correction:{store.scope_id}:{request_id}",))
            if not cursor.fetchone()[0]:
                return
        record = store.get("batch_correction_request", request_id)
        if not record or record["status"] in ("published", "failed"):
            return
        attempts = record.get("attempts", 0) + 1
        request = {**record, "attempts": attempts}
        try:
            snapshot = archive_input.load_snapshot(spark, request["snapshot_uri"])
            if (snapshot.scope_id, snapshot.replay_id) != (store.scope_id, store.replay_id):
                raise ValueError("Correction input belongs to a different replay")
            first, end = map(datetime.fromisoformat, (request["first"], request["end"]))
            approved, decisions, windows = index.correction_plan(spark, snapshot, int(first.timestamp()),
                                                                  int(end.timestamp()))
            staged = _stage(spark, index, snapshot, approved, windows, first, zones, store)
            group_id = stable_id([store.scope_id, store.replay_id, snapshot.input_snapshot_id, request_id])
            root = f"{hdfs_root(config)}/archive/corrections/{group_id}"
            with WebHDFS(config) as hdfs:
                audit = publish_json(hdfs, f"{root}/decisions.json",
                                     {"input_snapshot_id": snapshot.input_snapshot_id, "decisions": decisions})
                results = []
                for manifest, identifier, version, counts, totals in staged:
                    artifact = publish_json(hdfs, f"{root}/{identifier}.json",
                                            {**manifest, "input_snapshot_id": identifier})
                    results.append((manifest, identifier, version, counts, totals, artifact["uri"]))
            with store.locked("batch") as conn:
                _publish(conn, store, snapshot, results, request_id, {**request, "decisions_uri": audit["uri"]})
        except Exception as error:
            store.put("batch_correction_request", [(request_id, {
                **request, "status": "failed" if attempts >= 3 else "retry_wait", "error": str(error)[:2000],
            }, None, None)], replace=True)
            raise
