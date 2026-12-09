# 2.3 · Stream 1: phát cảnh báo ra Kafka taxi-alerts.
# Guide: docs/guide/pipeline/04-demand-alerts.md; docs/guide/contracts.md ("Hai loại cảnh báo")
"""Publisher cảnh báo. ``publish`` chỉ trả về khi mọi thông điệp đã được xác nhận.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.alert_publisher``

Lỗi thì để exception bay ra: micro-batch thất bại và kho chưa được ghi. Không có exactly-once xuyên
Kafka/kho: retry có thể gửi lại cùng ``alert_id``, consumer khử trùng theo ID đó.
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Mapping, Optional, Protocol, Sequence

from pyspark.sql import SparkSession

Alert = Dict[str, Any]
DEFAULT_ALERTS_TOPIC = "taxi-alerts"


def alert_key(alert: Alert) -> str:
    """Kafka key: ``<replay_id>/<zone_id>``."""
    return f"{alert['replay_id']}/{alert['zone_id']}"


def _json_default(value: Any) -> str:
    """``date``/``datetime`` (ví dụ ``series_end`` của gradient) ghi theo ISO 8601."""
    if hasattr(value, "isoformat"):
        return value.isoformat()
    raise TypeError(f"Không ghi được {type(value).__name__} vào thông điệp")


def alert_value(alert: Alert) -> str:
    return json.dumps(alert, ensure_ascii=False, sort_keys=True, default=_json_default)


class AlertPublisher(Protocol):
    def publish(self, alerts: Sequence[Alert]) -> None:
        """Gửi và chờ ack toàn bộ ``alerts``; lỗi thì ném exception."""
        ...


class KafkaAlertPublisher:
    """Ghi bằng Spark batch với ``acks=all``. Lệnh ``save`` trả về nghĩa là broker đã ack."""

    def __init__(
        self,
        spark: SparkSession,
        bootstrap_servers: str,
        topic: str = DEFAULT_ALERTS_TOPIC,
        options: Optional[Mapping[str, str]] = None,
    ) -> None:
        self.spark = spark
        self.topic = topic
        self.options = {**(options or {}), "kafka.bootstrap.servers": bootstrap_servers, "kafka.acks": "all"}

    def publish(self, alerts: Sequence[Alert]) -> None:
        if not alerts:
            return
        rows = [(alert_key(a), alert_value(a)) for a in alerts]
        (
            self.spark.createDataFrame(rows, "key string, value string")
            .coalesce(1)
            .write.format("kafka")
            .options(**self.options)
            .option("topic", self.topic)
            .save()
        )


class ConsoleAlertPublisher:
    """In cảnh báo ra màn hình để chạy thử. In xong coi như đã ack."""

    def publish(self, alerts: Sequence[Alert]) -> None:
        for alert in alerts:
            print(f"ALERT key={alert_key(alert)} {alert_value(alert)}", flush=True)


class RecordingPublisher:
    """Gửi qua ``inner``; **sau khi ack** mới giao cảnh báo cho ``store.record_alerts`` để API đọc lại."""

    def __init__(self, inner: AlertPublisher, store: Any) -> None:
        self.inner, self.store = inner, store

    def publish(self, alerts: Sequence[Alert]) -> None:
        self.inner.publish(alerts)  # lỗi thì ném ra, không ghi nhận gì
        self.store.record_alerts([json.loads(alert_value(a)) for a in alerts])


class InMemoryAlertPublisher:
    """Cho test. ``failures`` lần gọi đầu ném lỗi để giả lập Kafka hỏng."""

    def __init__(self, failures: int = 0) -> None:
        self.failures = failures
        self.published: List[Alert] = []
        self.attempted: List[Alert] = []
        self.calls = 0

    def publish(self, alerts: Sequence[Alert]) -> None:
        self.calls += 1
        copies = [json.loads(alert_value(a)) for a in alerts]  # Cũng kiểm tra thông điệp ghi được JSON.
        self.attempted.extend(copies)
        if self.failures > 0:
            self.failures -= 1
            raise ConnectionError("Kafka không xác nhận (lỗi giả lập)")
        self.published.extend(copies)


def _demo() -> None:
    alert = {"replay_id": "demo-01", "zone_id": 161, "alert_id": "a-1", "request_count": 21}
    ConsoleAlertPublisher().publish([alert])

    class Store:
        recorded: List[Alert] = []

        def record_alerts(self, alerts):
            self.recorded.extend(alerts)

    store = Store()
    RecordingPublisher(InMemoryAlertPublisher(), store).publish([alert])
    try:
        RecordingPublisher(InMemoryAlertPublisher(failures=1), store).publish([alert])
    except ConnectionError as error:
        print(f"lỗi Kafka: {error}; kho API không ghi thêm")
    print(f"RecordingPublisher ghi nhận {len(store.recorded)} cảnh báo đã ack, key={alert_key(alert)}")
    assert store.recorded == [alert] and alert_key(alert) == "demo-01/161"
    print("OK")


if __name__ == "__main__":
    _demo()
