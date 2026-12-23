"""PostgreSQL storage and locking for replay state."""

import json
import re
import os
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal

from .connection import get_dsn, init_schema, managed_connection, read_sql, transaction


def json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    raise TypeError(f"Cannot encode {type(value).__name__}")


def json_value(value):
    from psycopg2.extras import Json

    return Json(value, dumps=lambda data: json.dumps(data, default=json_default, allow_nan=False))


def item_key(value):
    return json.dumps(value, separators=(",", ":"), default=json_default)


def rows(connection, statement, parameters=()):
    from psycopg2.extras import RealDictCursor

    with connection.cursor(cursor_factory=RealDictCursor) as cursor:
        cursor.execute(statement, parameters)
        return [dict(row) for row in cursor.fetchall()]


def execute(connection, statement, parameters=()):
    with connection.cursor() as cursor:
        cursor.execute(statement, parameters)
        return cursor.rowcount


class ReplayStateStore:
    def __init__(self, dsn, scope_id, replay_id):
        if not isinstance(replay_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", replay_id):
            raise ValueError("replay_id must start with a letter or digit and contain at most 128 characters")
        if not isinstance(scope_id, str) or not scope_id.strip():
            raise ValueError("scope_id is required")
        self.dsn = dsn
        self.scope_id = scope_id
        self.replay_id = replay_id

    @classmethod
    def from_config(cls, config, role="oltp"):
        replay = config["replay"]
        if role not in ("oltp", "olap"):
            raise ValueError(f"Unknown warehouse role {role}")
        settings = config["warehouse"]
        split = settings.get(f"{role}_dsn")
        if config.get("topology") == "parallel":
            split = split or os.getenv(f"POSTGRES_{role.upper()}_DSN")
            if not split:
                raise ValueError(f"Set warehouse.{role}_dsn or POSTGRES_{role.upper()}_DSN for parallel workers")
        store = cls(get_dsn(split or settings.get("dsn")), replay["scope_id"], replay["replay_id"])
        store.role = role if split else None
        return store

    def initialize(self):
        role = getattr(self, "role", None)
        with transaction(self.dsn) as conn:
            execute(conn, "SELECT pg_advisory_xact_lock(528400917)")
            base = read_sql("schema.sql")
            additions = read_sql("integration_schema.sql")
            if role:
                analytics, operations = base.split("-- @oltp", 1)
                changes, shared = additions.split("-- @shared", 1)
                analytic_changes, rest = changes.split("-- @oltp", 1)
                operational_changes, series = rest.split("-- @olap", 1)
                if role == "olap":
                    base, additions = analytics, analytic_changes + series + shared
                else:
                    # Kho 3A (OLTP): thuần PostgreSQL B-Tree tốc độ cao, không cài PostGIS.
                    base = operations
                    additions = operational_changes + shared
            execute(conn, base)
            execute(conn, additions)
            if role == "oltp":
                execute(conn, read_sql("dispatch_target.sql"))

    def replay_clock(self, config):
        from ..shared.clock import SharedClock, SimulationClock

        if config.get("mode") == "demo" and self.get("run", "simulation"):
            return SharedClock(self)
        launch = self.get("run", "launch") or {}
        return SimulationClock.from_config(config, wall_start=launch.get("wall_start"))

    @contextmanager
    def stream_owner(self):
        """Keep one consumer per replay checkpoint, including across CLI invocations."""
        with managed_connection(self.dsn) as owner:
            owner.autocommit = True
            locked = rows(owner, "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired",
                          (f"mvp:{self.replay_id}",))[0]["acquired"]
            if not locked:
                raise RuntimeError(f"A stream is already running for replay {self.replay_id}")
            previous = rows(owner, """
                SELECT scope_id FROM mvp_state WHERE kind = 'run' AND scope_id <> %s
                  AND ((item_key = '"launch"' AND payload #>> '{identity,replay_id}' = %s)
                    OR (item_key = '"stream"' AND payload->>'replay_id' = %s))
            """, (self.scope_id, self.replay_id, self.replay_id))
            if previous:
                raise ValueError(f"Replay {self.replay_id} already belongs to scope {previous[0]['scope_id']}")
            self.put("run", [("stream", {"replay_id": self.replay_id}, None, None)])
            yield

    @contextmanager
    def locked(self, name):
        with transaction(self.dsn) as conn:
            execute(conn, "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"{name}:{self.scope_id}",))
            yield conn

    def select(self, kind, condition="", parameters=(), *, conn=None):
        with transaction(conn or self.dsn) as tx:
            return rows(tx, """
                SELECT item_key, event_at, entity_id, payload FROM mvp_state
                WHERE scope_id = %s AND kind = %s
            """ + condition, (self.scope_id, kind, *parameters))

    def get(self, kind, key, *, conn=None):
        found = self.select(kind, " AND item_key = %s", (item_key(key),), conn=conn)
        return found[0]["payload"] if found else None

    def put(self, kind, entries, *, conn=None, replace=False):
        from psycopg2.extras import execute_values

        values = [(self.scope_id, kind, item_key(key), at, entity, json_value(payload))
                  for key, payload, at, entity in entries]
        if not values:
            return
        conflict = ("DO UPDATE SET payload = EXCLUDED.payload, event_at = EXCLUDED.event_at, "
                    "entity_id = EXCLUDED.entity_id" if replace else "DO NOTHING")
        with transaction(conn or self.dsn) as tx, tx.cursor() as cursor:
            execute_values(cursor, """
                INSERT INTO mvp_state (scope_id, kind, item_key, event_at, entity_id, payload)
                VALUES %s ON CONFLICT (scope_id, kind, item_key)
            """ + conflict, values)
