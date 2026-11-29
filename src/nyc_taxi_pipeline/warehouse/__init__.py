"""Data Warehouse & PostGIS Operations (Bước 3.1–3.3 | Bảo)."""
from __future__ import annotations

from nyc_taxi_pipeline.warehouse.archive_repository import (
    mark_journal_archived,
    read_archive_receipts,
    record_archive_receipt,
)
from nyc_taxi_pipeline.warehouse.batch_repository import (
    begin_batch_run,
    publish_batch_run,
    read_baseline_pair,
    read_latest_trend,
    stage_baselines,
    stage_daily_pickups,
    stage_gradients,
)
from nyc_taxi_pipeline.warehouse.connection import (
    SCHEMA_SQL_PATH,
    SQL_DIR,
    check_postgis,
    connect_postgres,
    get_dsn,
    init_schema,
    managed_connection,
    parse_iso_timestamp,
    read_sql,
    transaction,
)
from nyc_taxi_pipeline.warehouse.demand_repository import (
    finalize_stream_window,
    upsert_stream_lifecycle_totals,
    upsert_stream_request_total,
)
from nyc_taxi_pipeline.warehouse.matching_repository import (
    commit_dispatch,
    expire_requests,
    extend_request,
    find_candidates,
    register_ride_request,
    reject_pair,
    reserve_pair,
    start_solo,
)
from nyc_taxi_pipeline.warehouse.minute_repository import (
    read_rolling_60m_pickups,
    upsert_minute_total,
)
from nyc_taxi_pipeline.warehouse.retention import cleanup_operational_data
from nyc_taxi_pipeline.warehouse.schedule_repository import (
    DropoffLease,
    PickupLease,
    ScheduleRepository,
    acknowledge_dropoff,
    acknowledge_pickup,
    claim_dropoff,
    claim_pickup,
    complete_request,
    quarantine_dropoff,
)
from nyc_taxi_pipeline.warehouse.zone_loader import (
    load_zone_lookup,
    parse_zone_boundaries_geojson,
    parse_zone_lookup_rows,
    resolve_zone_entry_from_manifest,
)

__all__ = [
    "SCHEMA_SQL_PATH",
    "SQL_DIR",
    "get_dsn",
    "connect_postgres",
    "managed_connection",
    "transaction",
    "read_sql",
    "parse_iso_timestamp",
    "init_schema",
    "check_postgis",
    "resolve_zone_entry_from_manifest",
    "parse_zone_lookup_rows",
    "parse_zone_boundaries_geojson",
    "load_zone_lookup",
    "begin_batch_run",
    "stage_baselines",
    "stage_gradients",
    "stage_daily_pickups",
    "publish_batch_run",
    "read_baseline_pair",
    "read_latest_trend",
    "upsert_stream_request_total",
    "upsert_stream_lifecycle_totals",
    "finalize_stream_window",
    "upsert_minute_total",
    "read_rolling_60m_pickups",
    "register_ride_request",
    "find_candidates",
    "reserve_pair",
    "commit_dispatch",
    "start_solo",
    "reject_pair",
    "extend_request",
    "expire_requests",
    "PickupLease",
    "DropoffLease",
    "ScheduleRepository",
    "claim_pickup",
    "acknowledge_pickup",
    "claim_dropoff",
    "acknowledge_dropoff",
    "quarantine_dropoff",
    "complete_request",
    "record_archive_receipt",
    "read_archive_receipts",
    "mark_journal_archived",
    "cleanup_operational_data",
]
