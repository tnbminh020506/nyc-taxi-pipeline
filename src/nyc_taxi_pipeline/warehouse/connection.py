"""Bước 3.1 | Bảo | Quản lý kết nối PostgreSQL/PostGIS và khởi tạo schema.

Tasks thực hiện (docs/guide/warehouse/):
- Task 01 (01-schema.md): 3.1 · Schema phân tích và vận hành (khởi tạo DDL PostGIS & quản lý kết nối).
- Hạ tầng dùng chung cho Task 02 -> Task 07.
"""
from __future__ import annotations

import logging
import os
from threading import Lock, BoundedSemaphore
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator, Optional, Union

log = logging.getLogger(__name__)

DEFAULT_DSN_ENV = "POSTGRES_DSN"
DEFAULT_DSN = "postgresql://postgres:postgres@localhost:5432/nyc_taxi"
_active_transaction = ContextVar("warehouse_transaction", default=None)

WAREHOUSE_DIR = Path(__file__).resolve().parent
SQL_DIR = WAREHOUSE_DIR / "sql"
SCHEMA_SQL_PATH = SQL_DIR / "schema.sql"
REPO_ROOT = WAREHOUSE_DIR.parents[2]


def get_dsn(dsn: Optional[str] = None, env_var: str = DEFAULT_DSN_ENV) -> str:
    """Lấy chuỗi kết nối PostgreSQL từ tham số trực tiếp hoặc biến môi trường."""
    if dsn and dsn.strip():
        return dsn.strip()
    env_val = os.environ.get(env_var, "").strip()
    if env_val:
        return env_val
    return DEFAULT_DSN


def connect_postgres(dsn: Optional[str] = None) -> Any:
    """Mở kết nối PostgreSQL qua psycopg2 (hoặc psycopg v3 nếu có)."""
    resolved_dsn = get_dsn(dsn)
    try:
        import psycopg2  # type: ignore

        return psycopg2.connect(resolved_dsn)
    except ImportError:
        try:
            import psycopg  # type: ignore

            return psycopg.connect(resolved_dsn)
        except ImportError as exc:
            raise RuntimeError(
                "Cần cài đặt thư viện 'psycopg2-binary' (hoặc 'psycopg') để kết nối PostgreSQL: "
                "pip install psycopg2-binary"
            ) from exc


@contextmanager
def managed_connection(conn_or_dsn: Optional[Union[str, Any]] = None) -> Iterator[Any]:
    """Context manager tự động đóng kết nối nếu truyền chuỗi DSN, giữ nguyên nếu là connection có sẵn."""
    if conn_or_dsn is None or isinstance(conn_or_dsn, str):
        conn = connect_postgres(conn_or_dsn)
        try:
            yield conn
        finally:
            conn.close()
    else:
        yield conn_or_dsn


_pool_lock = Lock()
_pools = {}


@contextmanager
def pooled_connection(dsn):
    from psycopg2.pool import ThreadedConnectionPool

    with _pool_lock:
        if dsn not in _pools:
            limit = int(os.getenv("WAREHOUSE_POOL_SIZE", "8"))
            if limit < 1:
                raise ValueError("WAREHOUSE_POOL_SIZE must be positive")
            _pools[dsn] = ThreadedConnectionPool(1, limit, dsn), BoundedSemaphore(limit)
        pool, slots = _pools[dsn]
    with slots:
        conn = pool.getconn()
        broken = False
        if conn.closed:
            pool.putconn(conn, close=True)
            conn = pool.getconn()
        try:
            yield conn
        except Exception:
            broken = bool(conn.closed)
            raise
        finally:
            pool.putconn(conn, close=broken or bool(conn.closed))


@contextmanager
def transaction(conn_or_dsn: Optional[Union[str, Any]] = None) -> Iterator[Any]:
    """Mở một transaction nguyên tử (commit khi thành công, rollback khi có lỗi)."""
    if conn_or_dsn is not None and conn_or_dsn is _active_transaction.get():
        yield conn_or_dsn
        return
    context = (pooled_connection(get_dsn(conn_or_dsn)) if conn_or_dsn is None or isinstance(conn_or_dsn, str)
               else managed_connection(conn_or_dsn))
    with context as conn:
        token = _active_transaction.set(conn)
        try:
            yield conn
            conn.commit()
        except Exception:
            if not getattr(conn, "closed", False):
                try:
                    conn.rollback()
                except Exception:
                    log.debug("Rollback failed on broken connection", exc_info=True)
            raise
        finally:
            _active_transaction.reset(token)


def read_sql(relative_path: Union[str, Path]) -> str:
    """Đọc nội dung câu lệnh SQL trong thư mục warehouse/sql/."""
    path = Path(relative_path)
    if not path.is_absolute():
        path = SQL_DIR / path
    return path.read_text(encoding="utf-8")


def parse_iso_timestamp(value: Any) -> datetime:
    """Chuyển chuỗi ISO 8601 có múi giờ (bao gồm hậu tố Z) sang datetime aware."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError(f"Mốc thời gian thiếu múi giờ (tzinfo): {value!r}")
        return value
    text = str(value or "").strip()
    if not text:
        raise ValueError("Mốc thời gian bị trống")
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        raise ValueError(f"Mốc thời gian bắt buộc có múi giờ (offset/UTC): {value!r}")
    return dt


def init_schema(
    conn_or_dsn: Optional[Union[str, Any]] = None,
    schema_sql_path: Union[str, Path] = SCHEMA_SQL_PATH,
) -> None:
    """Thực thi DDL trong warehouse/sql/schema.sql để khởi tạo PostGIS, bảng và index."""
    sql_text = Path(schema_sql_path).read_text(encoding="utf-8")
    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql_text)
    log.info("Đã khởi tạo schema PostgreSQL/PostGIS từ %s", schema_sql_path)


def check_postgis(conn_or_dsn: Optional[Union[str, Any]] = None) -> str:
    """Kiểm tra phiên bản PostGIS đang hoạt động trong cơ sở dữ liệu."""
    with managed_connection(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT PostGIS_Version();")
            row = cur.fetchone()
            return str(row[0]) if row else ""


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Khởi tạo schema PostgreSQL/PostGIS (Task 01).")
    parser.add_argument("--dsn", default=None, help="Chuỗi kết nối PostgreSQL (mặc định đọc POSTGRES_DSN).")
    parser.add_argument("--init", action="store_true", help="Thực thi schema.sql để tạo đủ 18 bảng.")
    args = parser.parse_args()
    if args.init:
        init_schema(args.dsn)
        print("OK: Đã khởi tạo schema.sql. PostGIS:", check_postgis(args.dsn))
    else:
        print(f"[warehouse.connection] DSN={get_dsn(args.dsn)} | schema={SCHEMA_SQL_PATH}")
