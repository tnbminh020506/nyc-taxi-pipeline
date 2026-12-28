"""Cấu hình chung cho bộ test pipeline: marker, tag riêng mỗi lượt và ghi kết quả ra output/.

* ``unit``: không cần hạ tầng.
* ``infra``: cần ``postgres``, ``analytics`` và ``kafka`` của docker compose.

Mỗi lượt chạy có một ``run_id`` (biến ``PIPELINE_TEST_RUN_ID`` hoặc sinh tự động) và ghi
``output/pipeline-tests/<run_id>/results.jsonl``.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
for path in (str(ROOT / "src"), str(ROOT), str(HERE)):
    if path not in sys.path:
        sys.path.insert(0, path)

RUN_ID = os.environ.get("PIPELINE_TEST_RUN_ID") or datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-") + uuid4().hex[:6]
RUN_DIR = ROOT / "output" / "pipeline-tests" / RUN_ID

# Địa chỉ trong mạng compose. Ghi đè bằng biến môi trường khi chạy ngoài compose.
OLTP_DSN = os.environ.get("POSTGRES_OLTP_DSN", "postgresql://postgres:postgres@postgres:5432/nyc_taxi")
OLAP_DSN = os.environ.get("POSTGRES_OLAP_DSN", "postgresql://postgres:postgres@analytics:5432/taxi_analytics")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def pytest_configure(config):
    config.addinivalue_line("markers", "unit: không cần hạ tầng, nhanh")
    config.addinivalue_line("markers", "infra: cần postgres, analytics, kafka của docker compose")
    RUN_DIR.mkdir(parents=True, exist_ok=True)


def pytest_runtest_logreport(report):
    """Ghi từng kết quả (kể cả xfail/xpass) để người khác đối chiếu."""
    if report.when != "call" and not (report.when == "setup" and report.outcome != "passed"):
        return
    outcome = report.outcome
    if hasattr(report, "wasxfail"):
        outcome = "xfail" if report.outcome == "skipped" else "xpass"
    line = {
        "at": datetime.now(timezone.utc).isoformat(), "test": report.nodeid, "when": report.when,
        "outcome": outcome, "seconds": round(report.duration, 3),
        "reason": getattr(report, "wasxfail", None),
    }
    with (RUN_DIR / "results.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(line, ensure_ascii=False) + "\n")


@pytest.fixture(scope="session")
def run_dir() -> Path:
    return RUN_DIR


@pytest.fixture(scope="session")
def tag() -> str:
    """Định danh riêng của lượt chạy cho scope, replay và tên topic."""
    return uuid4().hex[:10]


@pytest.fixture
def case_tag() -> str:
    """Định danh riêng của từng ca (khi một ca cần dữ liệu tách hẳn)."""
    return uuid4().hex[:10]


@pytest.fixture(scope="session")
def dsns() -> dict:
    return {"oltp": OLTP_DSN, "olap": OLAP_DSN, "kafka": KAFKA}


def wait_for(condition, timeout, *, interval=0.25, what="điều kiện"):
    """Chờ theo điều kiện có timeout, không ngủ mù."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = condition()
            if value:
                return value
        except Exception as error:  # chưa sẵn sàng
            last = error
        time.sleep(interval)
    raise TimeoutError(f"quá {timeout}s chờ {what} (lỗi cuối: {last!r})")


@pytest.fixture(scope="session")
def wait():
    return wait_for


if __name__ == "__main__":
    # Chạy nhanh mức 1 (không cần hạ tầng).
    raise SystemExit(pytest.main([str(HERE), "-q", "-m", "unit"]))
