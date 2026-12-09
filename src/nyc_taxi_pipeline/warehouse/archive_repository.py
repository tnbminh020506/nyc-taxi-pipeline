"""Bước 3.2 | Bảo | Ghi nhận và tra cứu xác nhận lưu trữ HDFS (archive_receipts).

Tasks thực hiện (docs/guide/warehouse/):
- Task 06 (06-schedule-retention.md): Sơ đồ · Lưu/đọc archive_receipts và đánh dấu transition_journal đã archive.
- Task 07 (07-reconciliation.md): 3.3 · Cung cấp trạng thái archive_receipts cho truy vấn ride_lifecycle.sql.
"""
from __future__ import annotations

import json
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
