"""Giám sát nguồn dữ liệu cho Ingestion layer (ING-T5):
- Phát hiện thay đổi schema GBFS (missing/extra fields, đổi version).
- Theo dõi độ phủ dữ liệu theo trạm (station coverage) và xuất báo cáo.
- Đo Kafka consumer lag theo topic/partition.
"""
from __future__ import annotations

import argparse
import json
import logging
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

log = logging.getLogger("gbfs.monitoring")

EXPECTED_GBFS_FIELDS: dict[str, set[str]] = {
    "station_information": {"station_id", "name", "lat", "lon"},
    "station_status": {
        "station_id",
        "num_bikes_available",
        "num_docks_available",
        "is_installed",
        "is_renting",
        "is_returning",
        "last_reported",
    },
    # GBFS 2.x uses bike_id while GBFS 3.0 uses vehicle_id.  The detector
    # treats either identifier as satisfying this logical requirement.
    "free_bike_status": {"bike_id", "vehicle_id", "lat", "lon", "is_reserved", "is_disabled"},
}


def _extract_items(feed_name: str, feed: dict[str, Any]) -> list[dict[str, Any]]:
    data = feed.get("data") or {}
    if feed_name in ("station_information", "station_status"):
        items = data.get("stations")
        return items if isinstance(items, list) else []
    if feed_name == "free_bike_status":
        items = data.get("bikes") if "bikes" in data else data.get("vehicles")
        return items if isinstance(items, list) else []
    return []


def detect_gbfs_schema_drift(
    feed_name: str,
    feed: dict[str, Any],
    expected_fields: Optional[set[str]] = None,
) -> dict[str, Any]:
    """Kiểm tra thay đổi schema của một snapshot GBFS.

    Trả về dict gồm:
    - version: phiên bản GBFS trong payload (nếu có)
    - item_count: số phần tử
    - missing_fields: các trường bắt buộc bị thiếu ở phần tử mẫu
    - extra_fields: các trường mới xuất hiện ở phần tử mẫu
    - has_drift: True nếu thiếu trường kỳ vọng hoặc không có phần tử nào hợp lệ
    """
    expected = expected_fields if expected_fields is not None else EXPECTED_GBFS_FIELDS.get(feed_name, set())
    items = _extract_items(feed_name, feed)
    version = feed.get("version")

    if not items:
        return {
            "feed_name": feed_name,
            "version": version,
            "item_count": 0,
            "missing_fields": sorted(expected),
            "extra_fields": [],
            "has_drift": bool(expected),
        }

    sample = items[0] if isinstance(items[0], dict) else {}
    actual = set(sample.keys())
    missing = sorted(expected - actual)
    if feed_name == "free_bike_status" and actual.intersection({"bike_id", "vehicle_id"}):
        missing = [field for field in missing if field not in {"bike_id", "vehicle_id"}]
    extra = sorted(actual - expected) if expected else []
    if feed_name == "free_bike_status" and actual.intersection({"bike_id", "vehicle_id"}):
        extra = [field for field in extra if field not in {"bike_id", "vehicle_id"}]

    return {
        "feed_name": feed_name,
        "version": version,
        "item_count": len(items),
        "missing_fields": missing,
        "extra_fields": extra,
        "has_drift": bool(missing),
    }


@dataclass
class SystemCoverage:
    system_id: str
    expected_stations: set[str] = field(default_factory=set)
    reported_stations: set[str] = field(default_factory=set)
    last_updated: Optional[Any] = None
    snapshots_seen: int = 0
    feed_type: str = "station"
    last_record_count: int = 0
    last_latency_s: Optional[float] = None
    max_latency_s: Optional[float] = None
    error_count: int = 0
    rate_limit_count: int = 0
    last_error: Optional[str] = None
    last_success_at: Optional[str] = None

    @property
    def coverage_pct(self) -> float:
        if not self.expected_stations:
            return 0.0
        covered = len(self.expected_stations & self.reported_stations)
        return round(covered * 100.0 / len(self.expected_stations), 2)

    @property
    def missing_stations(self) -> list[str]:
        return sorted(self.expected_stations - self.reported_stations)

    def to_dict(self) -> dict[str, Any]:
        last_updated = self.last_updated.isoformat() if isinstance(self.last_updated, datetime) else self.last_updated
        return {
            "system_id": self.system_id,
            "expected_count": len(self.expected_stations),
            "reported_count": len(self.reported_stations),
            "coverage_pct": self.coverage_pct,
            "missing_count": len(self.missing_stations),
            "missing_sample": self.missing_stations[:20],
            "last_updated": last_updated,
            "snapshots_seen": self.snapshots_seen,
            "feed_type": self.feed_type,
            "last_record_count": self.last_record_count,
            "last_latency_s": self.last_latency_s,
            "max_latency_s": self.max_latency_s,
            "error_count": self.error_count,
            "rate_limit_count": self.rate_limit_count,
            "last_error": self.last_error,
            "last_success_at": self.last_success_at,
        }


def _parse_datetime(value: Optional[Any]) -> Optional[datetime]:
    """Parse the POSIX/ISO timestamps accepted by the GBFS normalizers."""
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    else:
        try:
            # Keep the project's existing GBFS timestamp rules in one place.
            from common.schemas.station_status import to_dt

            parsed = to_dt(value)
        except (TypeError, ValueError, OverflowError):
            return None
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _update_latency(sc: SystemCoverage, feed_last_updated: Optional[Any], fetched_at: Optional[datetime]) -> None:
    fetched_dt = _parse_datetime(fetched_at) or datetime.now(timezone.utc)
    sc.last_success_at = fetched_dt.isoformat()
    updated_dt = _parse_datetime(feed_last_updated)
    if updated_dt is None:
        return
    latency_s = max(0.0, (fetched_dt - updated_dt).total_seconds())
    sc.last_latency_s = latency_s
    sc.max_latency_s = latency_s if sc.max_latency_s is None else max(sc.max_latency_s, latency_s)


class StationCoverageTracker:
    """Theo dõi độ phủ dữ liệu theo trạm giữa station_information và station_status."""

    def __init__(self) -> None:
        self._systems: dict[str, SystemCoverage] = {}
        self._lock = threading.RLock()

    def _get(self, system_id: str) -> SystemCoverage:
        if system_id not in self._systems:
            self._systems[system_id] = SystemCoverage(system_id=system_id)
        return self._systems[system_id]

    def update_information(self, system_id: str, station_ids: list[str]) -> None:
        with self._lock:
            sc = self._get(system_id)
            sc.feed_type = "station"
            sc.expected_stations = {str(s) for s in station_ids if s is not None}

    def set_feed_type(self, system_id: str, feed_type: str) -> None:
        if feed_type not in {"station", "vehicle"}:
            raise ValueError(f"unsupported feed type: {feed_type}")
        with self._lock:
            self._get(system_id).feed_type = feed_type

    def update_status(
        self,
        system_id: str,
        station_ids: list[str],
        last_updated: Optional[Any] = None,
        fetched_at: Optional[datetime] = None,
    ) -> SystemCoverage:
        with self._lock:
            sc = self._get(system_id)
            sc.feed_type = "station"
            sc.reported_stations = {str(s) for s in station_ids if s is not None}
            sc.last_updated = last_updated
            sc.last_record_count = len(station_ids)
            sc.snapshots_seen += 1
            _update_latency(sc, last_updated, fetched_at)
            return sc

    def update_vehicles(
        self,
        system_id: str,
        count: int,
        feed_last_updated: Optional[Any] = None,
        fetched_at: Optional[datetime] = None,
    ) -> SystemCoverage:
        with self._lock:
            sc = self._get(system_id)
            sc.feed_type = "vehicle"
            sc.last_record_count = max(0, int(count))
            sc.last_updated = feed_last_updated
            sc.snapshots_seen += 1
            _update_latency(sc, feed_last_updated, fetched_at)
            return sc

    def record_error(self, system_id: str, error_msg: str, is_rate_limit: bool = False) -> None:
        with self._lock:
            sc = self._get(system_id)
            if is_rate_limit:
                sc.rate_limit_count += 1
            else:
                sc.error_count += 1
            sc.last_error = str(error_msg)

    def format_table(self) -> str:
        """Return a compact human-readable health table for logs/terminals."""
        headers = ("system_id", "feed", "count", "snapshots", "latency_s", "errors", "429s", "last_success_at")
        rows = [headers]
        with self._lock:
            for system_id, sc in sorted(self._systems.items()):
                rows.append(
                    (
                        system_id,
                        sc.feed_type,
                        str(sc.last_record_count),
                        str(sc.snapshots_seen),
                        "" if sc.last_latency_s is None else f"{sc.last_latency_s:.3f}",
                        str(sc.error_count),
                        str(sc.rate_limit_count),
                        sc.last_success_at or "",
                    )
                )
        widths = [max(len(str(row[index])) for row in rows) for index in range(len(headers))]
        return "\n".join(
            " | ".join(str(value).ljust(widths[index]) for index, value in enumerate(row))
            for row in rows
        )

    def summary(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {sid: sc.to_dict() for sid, sc in sorted(self._systems.items())}

    def export_report(self, output_path: str | Path) -> Path:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "systems": self.summary(),
        }
        path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        return path


def get_kafka_consumer_lag(
    bootstrap_servers: str,
    group_id: str,
    topics: list[str],
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Đo Kafka consumer lag cho danh sách topic theo consumer group."""
    try:
        from confluent_kafka import Consumer, TopicPartition
    except ImportError:
        return {"error": "confluent-kafka chưa được cài đặt", "topics": {}}

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    result: dict[str, Any] = {
        "bootstrap_servers": bootstrap_servers,
        "group_id": group_id,
        "measured_at": int(time.time()),
        "topics": {},
    }
    try:
        meta = consumer.list_topics(timeout=timeout)
        for topic in topics:
            tmeta = meta.topics.get(topic)
            if not tmeta or tmeta.error is not None:
                result["topics"][topic] = {"error": "topic không tồn tại hoặc lỗi metadata", "total_lag": None}
                continue
            tps = [TopicPartition(topic, pid) for pid in sorted(tmeta.partitions.keys())]
            committed = consumer.committed(tps, timeout=timeout)
            partitions_info = []
            total_lag = 0
            for tp in committed:
                low, high = consumer.get_watermark_offsets(tp, timeout=timeout, cached=False)
                comm_offset = tp.offset if tp.offset >= 0 else low
                lag = max(0, high - comm_offset)
                total_lag += lag
                partitions_info.append(
                    {
                        "partition": tp.partition,
                        "low_watermark": low,
                        "high_watermark": high,
                        "committed_offset": tp.offset,
                        "lag": lag,
                    }
                )
            result["topics"][topic] = {
                "total_lag": total_lag,
                "partitions": partitions_info,
            }
    finally:
        consumer.close()
    return result


def main() -> None:
    """Export an empty/current in-process report for operational tooling."""
    parser = argparse.ArgumentParser(description="GBFS source coverage report utility")
    parser.add_argument("--export", type=Path, help="path to write the coverage report JSON")
    args = parser.parse_args()
    if args.export:
        path = StationCoverageTracker().export_report(args.export)
        print(path)


if __name__ == "__main__":
    main()
