"""Bước 3.2 | Bảo | Ghi nhận và tra cứu xác nhận lưu trữ HDFS (archive_receipts).

Tasks thực hiện (docs/guide/warehouse/):
- Task 06 (06-schedule-retention.md): Sơ đồ · Lưu/đọc archive_receipts và đánh dấu transition_journal đã archive.
- Task 07 (07-reconciliation.md): 3.3 · Cung cấp trạng thái archive_receipts cho truy vấn ride_lifecycle.sql.
"""
from __future__ import annotations

import json
from datetime import timedelta
from uuid import uuid4
from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp
from nyc_taxi_pipeline.warehouse.replay_state import execute, item_key, rows
from typing import Any, Dict, Iterable, List, Mapping, Optional, Union

from nyc_taxi_pipeline.warehouse.connection import managed_connection, transaction


def record_archive_receipt(
    conn_or_dsn: Optional[Union[str, Any]],
    receipt: Mapping[str, Any],
) -> Dict[str, Any]:
    """Lưu hoặc cập nhật idempotent một archive receipt từ bộ ghi HDFS của Chính."""
    archive_id = str(receipt.get("archive_id") or receipt.get("receipt_uri") or receipt.get("sha256") or "").strip()
    if not archive_id:
        raise ValueError("archive receipt cần có 'archive_id' (hoặc 'receipt_uri' / 'sha256')")

    kind = str(receipt["kind"]).strip()
    if kind not in ("events", "journal", "admission"):
        raise ValueError(f"kind không hợp lệ: {kind!r}")
    status = str(receipt.get("status", "committed")).strip()
    if status not in ("pending", "committed", "failed"):
        raise ValueError(f"status không hợp lệ: {status!r}")

    covered = receipt.get("covered_ids") or receipt.get("event_ids") or receipt.get("entry_ids") or []
    sql = """
    INSERT INTO archive_receipts (
        archive_id, kind, status, scope_id, replay_id,
        hdfs_path, receipt_uri, sha256,
        topic, partition_id, offset_start, offset_end,
        covered_ids, metadata, recorded_at
    )
    VALUES (
        %(archive_id)s, %(kind)s, %(status)s, %(scope_id)s, %(replay_id)s,
        %(hdfs_path)s, %(receipt_uri)s, %(sha256)s,
        %(topic)s, %(partition_id)s, %(offset_start)s, %(offset_end)s,
        %(covered_ids)s::jsonb, %(metadata)s::jsonb, NOW()
    )
    ON CONFLICT (archive_id) DO UPDATE SET
        status       = EXCLUDED.status,
        hdfs_path    = EXCLUDED.hdfs_path,
        receipt_uri  = COALESCE(EXCLUDED.receipt_uri, archive_receipts.receipt_uri),
        sha256       = COALESCE(EXCLUDED.sha256, archive_receipts.sha256),
        offset_start = COALESCE(EXCLUDED.offset_start, archive_receipts.offset_start),
        offset_end   = COALESCE(EXCLUDED.offset_end, archive_receipts.offset_end),
        covered_ids  = EXCLUDED.covered_ids,
        metadata     = archive_receipts.metadata || EXCLUDED.metadata,
        recorded_at  = NOW()
    RETURNING archive_id, kind, status;
    """
    params = {
        "archive_id": archive_id,
        "kind": kind,
        "status": status,
        "scope_id": str(receipt["scope_id"]).strip(),
        "replay_id": str(receipt["replay_id"]).strip(),
        "hdfs_path": str(receipt["hdfs_path"]).strip(),
        "receipt_uri": receipt.get("receipt_uri"),
        "sha256": receipt.get("sha256"),
        "topic": receipt.get("topic"),
        "partition_id": int(receipt["partition"]) if receipt.get("partition") is not None else receipt.get("partition_id"),
        "offset_start": int(receipt["offset_start"]) if receipt.get("offset_start") is not None else None,
        "offset_end": int(receipt["offset_end"]) if receipt.get("offset_end") is not None else None,
        "covered_ids": json.dumps(list(covered), ensure_ascii=False),
        "metadata": json.dumps(dict(receipt.get("metadata") or {}), ensure_ascii=False, default=str),
    }

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()

    return {"archive_id": row[0], "kind": row[1], "status": row[2]}


def read_archive_receipts(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    replay_id: str,
    kind: Optional[str] = None,
    only_committed: bool = True,
) -> List[Dict[str, Any]]:
    """Đọc danh sách archive_receipts theo scope_id và replay_id."""
    sql = """
    SELECT
        archive_id, kind, status, scope_id, replay_id,
        hdfs_path, receipt_uri, sha256,
        topic, partition_id, offset_start, offset_end,
        covered_ids, metadata, recorded_at
    FROM archive_receipts
    WHERE scope_id = %(scope_id)s
      AND replay_id = %(replay_id)s
      AND (%(kind)s IS NULL OR kind = %(kind)s)
      AND (%(only_committed)s = FALSE OR status = 'committed')
    ORDER BY recorded_at ASC, archive_id ASC;
    """
    with managed_connection(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {
                    "scope_id": scope_id.strip(),
                    "replay_id": replay_id.strip(),
                    "kind": kind.strip() if kind else None,
                    "only_committed": bool(only_committed),
                },
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]


def mark_journal_archived(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    archive_id: str,
    journal_ids: Iterable[int],
) -> int:
    """Gắn mã archive_id đã committed lên các dòng transition_journal trước khi cho phép dọn."""
    ids = [int(x) for x in journal_ids]
    if not ids:
        return 0
    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE transition_journal
                SET archived_receipt_id = %s
                WHERE replay_id = %s AND journal_id = ANY(%s)
                """,
                (archive_id.strip(), replay_id.strip(), ids),
            )
            return int(cur.rowcount)


class PostgresArchiveRepository:
    def __init__(self, store):
        self.store = store

    def admission_backlog(self):
        with transaction(self.store.dsn) as conn:
            return rows(conn, """
                SELECT count(*) AS backlog FROM mvp_state
                WHERE scope_id = %s AND kind = 'admission' AND NOT archived
            """, (self.store.scope_id,))[0]["backlog"]

    def read_admission_watermark(self, replay):
        data = self.store.get("progress", "admission") or {}
        return tuple(parse_iso_timestamp(data[key]) if data.get(key) else None for key in ("watermark", "latest"))

    def find_decided(self, replay, offsets):
        found = self.store.select("admission", " AND item_key = ANY(%s)",
                                  ([item_key(offset) for offset in offsets],))
        return {(e["topic"], e["partition"], e["offset"]): e for e in (r["payload"] for r in found)}

    def find_accepted(self, replay, keys):
        found = self.store.select("accepted", " AND item_key = ANY(%s)", ([item_key(key) for key in keys],))
        return [tuple(row["payload"]) for row in found]

    def record_admissions(self, replay, entries, accepted_keys, latest_accepted):
        with self.store.locked("admission") as conn:
            self.store.put("admission", [
                ((e["topic"], e["partition"], e["offset"]), e, e["event_at"], e["entry_id"]) for e in entries
            ], conn=conn)
            self.store.put("accepted", [(key, key, None, None) for key in set(accepted_keys)], conn=conn)
            if latest_accepted is not None:
                self._advance(conn, "latest", latest_accepted)

    def commit_admission_watermark(self, replay, watermark):
        with self.store.locked("admission") as conn:
            self._advance(conn, "watermark", watermark)

    def _advance(self, conn, field, instant):
        data = self.store.get("progress", "admission", conn=conn) or {}
        if not data.get(field) or instant > parse_iso_timestamp(data[field]):
            self.store.put("progress", [("admission", {**data, field: instant}, None, None)], conn=conn, replace=True)

    def record_event_archive(self, receipt, *, conn=None):
        record_archive_receipt(conn or self.store.dsn, {
            **receipt, "scope_id": self.store.scope_id, "replay_id": self.store.replay_id,
            "archive_id": f"{self.store.scope_id}:{receipt['archive_id']}",
        })

    def claim_journal(self, *, limit, lease_seconds):
        from nyc_taxi_pipeline.ingestion.event_archive import JournalLease

        token = uuid4().hex
        lease = timedelta(seconds=lease_seconds)
        with transaction(self.store.dsn) as conn:
            admission = rows(conn, """
                WITH claimed AS (
                    SELECT item_key FROM mvp_state WHERE scope_id = %s AND kind = 'admission'
                      AND NOT archived AND (lease_until IS NULL OR lease_until <= now())
                    ORDER BY event_at NULLS LAST, item_key LIMIT %s FOR UPDATE SKIP LOCKED
                )
                UPDATE mvp_state s SET lease_token = %s, lease_until = now() + %s
                FROM claimed c WHERE s.scope_id = %s AND s.kind = 'admission' AND s.item_key = c.item_key
                RETURNING s.payload
            """, (self.store.scope_id, limit, token, lease, self.store.scope_id))
            journal = rows(conn, """
                WITH claimed AS (
                    SELECT journal_id FROM transition_journal WHERE replay_id = %s
                    AND archived_receipt_id IS NULL AND (archive_lease_until IS NULL OR archive_lease_until <= now())
                    ORDER BY journal_id LIMIT %s FOR UPDATE SKIP LOCKED
                )
                UPDATE transition_journal j SET archive_lease_token = %s, archive_lease_until = now() + %s
                FROM claimed c WHERE j.journal_id = c.journal_id
                RETURNING j.journal_id, j.entity_type, j.entity_id, j.action, j.from_status, j.to_status,
                    j.idempotency_key, j.details, j.occurred_at
            """, (self.store.replay_id, limit - len(admission), token, lease))
        entries = [r["payload"] for r in admission]
        entries.extend({
            **r, "kind": "journal", "entry_id": f"transition:{r['journal_id']}",
            "occurred_at": r["occurred_at"].isoformat(), "replay_id": self.store.replay_id,
            "scope_id": self.store.scope_id,
        } for r in journal)
        return [JournalLease(token, entry) for entry in entries]

    def acknowledge_journal(self, entries, receipt):
        with transaction(self.store.dsn) as conn:
            result = record_archive_receipt(conn, receipt)
            keys, tokens = zip(*entries)
            if receipt["kind"] == "admission":
                changed = execute(conn, """
                    UPDATE mvp_state s SET archived=true,lease_token=NULL,lease_until=NULL
                    FROM unnest(%s::text[],%s::text[]) AS v(id,token)
                    WHERE s.scope_id=%s AND s.kind='admission' AND s.entity_id=v.id AND s.lease_token=v.token
                """,(list(keys),list(tokens),self.store.scope_id))
            else:
                changed = execute(conn, """
                    UPDATE transition_journal j SET archived_receipt_id=%s,archive_lease_token=NULL,archive_lease_until=NULL
                    FROM unnest(%s::bigint[],%s::text[]) AS v(id,token)
                    WHERE j.replay_id=%s AND j.journal_id=v.id AND j.archive_lease_token=v.token
                """,(result["archive_id"],[int(k.removeprefix("transition:")) for k in keys],list(tokens),self.store.replay_id))
            if changed != len(entries):
                raise ValueError("Archive lease lost before journal acknowledgement")

    def receipts(self, *, conn=None):
        with transaction(conn or self.store.dsn) as tx:
            return rows(tx, """
                SELECT kind, receipt_uri, topic, partition_id, offset_start, offset_end
                FROM archive_receipts WHERE scope_id = %s AND replay_id = %s AND status = 'committed'
                ORDER BY topic, partition_id, offset_start, receipt_uri
            """, (self.store.scope_id, self.store.replay_id))


if __name__ == "__main__":
    import argparse
    import os
    import uuid

    parser = argparse.ArgumentParser(description="Smoke-test nhanh archive_repository (Task 06 & 07).")
    parser.add_argument("--dsn", default=os.environ.get("POSTGRES_DSN"), help="Chuỗi kết nối PostgreSQL/PostGIS.")
    args = parser.parse_args()
    if not args.dsn:
        print("[PASS][offline] archive_repository: module sẵn sàng (đặt POSTGRES_DSN để chạy smoke-test DB thật).")
    else:
        tag = f"smoke-arc-{uuid.uuid4().hex[:6]}"
        rec = record_archive_receipt(args.dsn, {
            "archive_id": f"arc-{tag}", "kind": "events", "status": "committed",
            "scope_id": tag, "replay_id": tag, "hdfs_path": f"hdfs:///{tag}.jsonl",
        })
        rows = read_archive_receipts(args.dsn, scope_id=tag, replay_id=tag)
        assert rec["status"] == "committed" and len(rows) == 1
        print("[PASS][live] archive_repository: record_archive_receipt + read_archive_receipts OK (", rec["archive_id"], ").")
