"""ClickHouse output sink and BigData table column mappings for Layer 3."""
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import re
import threading
import time
from typing import Any, Optional, Union
import uuid

from speed.lib.models import (
    AlertRecord,
    DeltaRecord,
    StationInfoRecord,
    StationStatusRtRecord,
    WeatherRecord,
    _parse_dt,
)
from speed.lib.sink_base import BaseSink, LatencyStats, _log_stats, stamp_written_ts

log = logging.getLogger("speed.sinks")

DEFAULT_DDL_DIR = Path(__file__).resolve().parents[2] / "serving" / "clickhouse" / "init"

# Exact column lists matching serving/clickhouse/init/010_realtime.sql (database: bigdata)
STATION_STATUS_COLUMNS = [
    "system_id",
    "station_id",
    "snapshot_ts",
    "last_reported",
    "event_ts",
    "num_bikes_available",
    "num_bikes_disabled",
    "num_docks_available",
    "num_docks_disabled",
    "num_ebikes_available",
    "is_installed",
    "is_renting",
    "is_returning",
    "vehicle_types_available",
    "operator",
    "h3_cell",
    "is_virtual",
    "low_battery_count",
    "low_battery_ratio",
    "source_version",
    "ingest_ts",
    "written_ts",
]

DIM_STATION_COLUMNS = [
    "system_id",
    "station_id",
    "name",
    "short_name",
    "lat",
    "lon",
    "capacity",
    "region_id",
    "operator",
    "h3_cell",
    "is_virtual",
    "is_charging",
    "extra",
    "source_version",
    "updated_at",
]

STATION_FLOW_RT_COLUMNS = [
    "system_id",
    "station_id",
    "window_start",
    "window_end",
    "bikes_in",
    "bikes_out",
    "net_flow",
    "avg_bikes",
    "ingested_at",
]

ALERTS_LOG_COLUMNS = [
    "alert_id",
    "system_id",
    "ts",
    "station_id",
    "alert_type",
    "severity",
    "metric_value",
    "threshold",
    "message",
    "resolved",
]

WEATHER_LATEST_COLUMNS = [
    "location_id",
    "time",
    "data_type",
    "latitude",
    "longitude",
    "fetch_time",
    "ingest_ts",
    "written_ts",
    "source",
    "interval_seconds",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "snowfall",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
    "visibility",
    "weather_code",
]


def _req_dt(value: Any, fallback: datetime) -> datetime:
    return _parse_dt(value) or fallback


def _opt_dt(value: Any) -> Optional[datetime]:
    return _parse_dt(value)


def _uint(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    return max(0, int(value))


def _uint16(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    return max(0, min(65535, int(value)))


def _opt_uint16(value: Any) -> Optional[int]:
    return max(0, min(65535, int(value))) if value is not None else None


def _uint8(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    return max(0, min(255, int(value)))


def _opt_uint8(value: Any) -> Optional[int]:
    return max(0, min(255, int(value))) if value is not None else None


def _uint8_bool(value: Any) -> int:
    return 1 if bool(value) else 0


class ClickHouseSink(BaseSink):
    """Thread-safe ClickHouse sink targeting serving/clickhouse/init/010_realtime.sql (bigdata)."""

    def __init__(
        self,
        host: str = "clickhouse",
        port: int = 8123,
        database: str = "bigdata",
        username: str = "bigdata",
        password: str = "bigdata123",
        ddl_path: Optional[Union[str, Path]] = None,
        full_tables: bool = True,
        auto_init: bool = True,
        max_retries: int = 5,
        backoff_s: float = 1.0,
        client: Any = None,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.database = database
        self.username = username
        self.password = password
        self.ddl_path = Path(ddl_path) if ddl_path is not None else DEFAULT_DDL_DIR
        self.full_tables = full_tables
        self.max_retries = max_retries
        self.backoff_s = backoff_s
        # Serialize all client calls because Spark runs 3 concurrent foreachBatch threads
        self._lock = threading.Lock()
        self._injected_client = client is not None
        self._client = client if client is not None else self._connect()
        self._table_columns_cache: dict[str, Optional[set[str]]] = {}
        self._warned_missing_cols: set[tuple[str, tuple[str, ...]]] = set()

        if auto_init:
            self.ensure_tables()

    def _connect(self):
        import clickhouse_connect  # type: ignore

        return clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            username=self.username,
            password=self.password,
        )

    def _run_with_retry(self, fn):
        with self._lock:
            for attempt in range(1, self.max_retries + 1):
                try:
                    if self._client is None:
                        self._client = self._connect()
                    return fn(self._client)
                except Exception as exc:  # noqa: BLE001
                    if attempt == self.max_retries:
                        log.error("ClickHouse failed after %d attempt(s): %s", attempt, exc)
                        raise
                    wait = self.backoff_s * (2 ** (attempt - 1))
                    log.warning("ClickHouse error (%s), retrying in %.1fs", exc, wait)
                    if not self._injected_client:
                        self._client = None
                    time.sleep(wait)

    def ensure_tables(self) -> None:
        """Apply ClickHouse DDL statements idempotently when serving/clickhouse/init/*.sql exists."""
        if not self.ddl_path.exists():
            log.info("ClickHouse DDL path %s not found; assuming tables already initialized", self.ddl_path)
            return

        sql_files = [self.ddl_path] if self.ddl_path.is_file() else sorted(self.ddl_path.glob("*.sql"))
        if not sql_files:
            log.info("No .sql files found in %s; skipping auto-init", self.ddl_path)
            return

        statements: list[str] = []
        for sql_file in sql_files:
            raw_sql = sql_file.read_text(encoding="utf-8")
            cleaned_lines = [
                line for line in raw_sql.splitlines() if not line.strip().startswith("--")
            ]
            sql_text = "\n".join(cleaned_lines)
            if self.database != "bigdata":
                sql_text = re.sub(r"\bbigdata\b", self.database, sql_text)
            statements.extend(stmt.strip() for stmt in sql_text.split(";") if stmt.strip())

        def _exec_ddl(client) -> None:
            for stmt in statements:
                client.command(stmt)

        self._run_with_retry(_exec_ddl)
        self._table_columns_cache.clear()

    def _get_table_columns(self, table: str) -> Optional[set[str]]:
        """Inspect ClickHouse table columns once so inserts write ingest_ts/written_ts when present."""
        if table in self._table_columns_cache:
            return self._table_columns_cache[table]
        if self._client is not None and not hasattr(self._client, "query"):
            self._table_columns_cache[table] = None
            return None

        full_table = f"{self.database}.{table}"

        def _exec_describe(client):
            return client.query(f"DESCRIBE TABLE {full_table}")

        res = self._run_with_retry(_exec_describe)
        cols = {str(row[0]) for row in getattr(res, "result_rows", ()) if row}
        resolved = cols if cols else None
        self._table_columns_cache[table] = resolved
        return resolved

    def _insert_rows(
        self,
        table: str,
        column_names: list[str],
        rows: list[list[Any]],
        batch_id: Optional[int] = None,
    ) -> None:
        if not rows:
            return
        full_table = f"{self.database}.{table}"
        existing_cols = self._get_table_columns(table)
        target_cols = column_names
        target_rows = rows
        if existing_cols is not None:
            keep_indices = [i for i, col in enumerate(column_names) if col in existing_cols]
            dropped = tuple(col for col in column_names if col not in existing_cols)
            if dropped and (table, dropped) not in self._warned_missing_cols:
                self._warned_missing_cols.add((table, dropped))
                log.warning(
                    "Table %s does not yet have columns %s; skipping them until DDL is updated",
                    full_table,
                    dropped,
                )
            if not keep_indices:
                return
            target_cols = [column_names[i] for i in keep_indices]
            target_rows = [[row[i] for i in keep_indices] for row in rows]

        def _exec_insert(client) -> None:
            client.insert(
                full_table,
                target_rows,
                column_names=target_cols,
            )

        self._run_with_retry(_exec_insert)

    def _status_rows(self, records: list[StationStatusRtRecord]) -> list[list[Any]]:
        now_dt = datetime.now(timezone.utc)
        rows: list[list[Any]] = []
        for r in records:
            written_dt = _req_dt(r.written_ts, now_dt)
            ingest_dt = _req_dt(r.ingest_ts, written_dt)
            event_dt = _req_dt(r.event_ts, ingest_dt)
            snapshot_dt = _req_dt(r.snapshot_ts, event_dt)
            vt_map = {str(k): _uint16(v) for k, v in (r.vehicle_types_available or {}).items()}
            rows.append([
                r.system_id,
                r.station_id,
                snapshot_dt,
                _opt_dt(r.last_reported),
                event_dt,
                _uint16(r.num_bikes_available),
                _uint16(r.num_bikes_disabled),
                _opt_uint16(r.num_docks_available),
                _uint16(r.num_docks_disabled),
                _opt_uint16(r.num_ebikes_available),
                _uint8_bool(r.is_installed),
                _uint8_bool(r.is_renting),
                _uint8_bool(r.is_returning),
                vt_map,
                r.operator or "",
                r.h3_cell,
                _uint8_bool(r.is_virtual),
                _opt_uint16(r.low_battery_count),
                float(r.low_battery_ratio) if r.low_battery_ratio is not None else None,
                r.source_version,
                ingest_dt,
                written_dt,
            ])
        return rows

    def _weather_rows(self, records: list[WeatherRecord]) -> list[list[Any]]:
        now_dt = datetime.now(timezone.utc)
        rows: list[list[Any]] = []
        for r in records:
            written_dt = _req_dt(r.written_ts, now_dt)
            fetch_dt = _req_dt(r.fetch_time, written_dt)
            ingest_dt = _req_dt(r.ingest_ts, fetch_dt)
            observed_dt = _req_dt(r.observed_at, fetch_dt).replace(microsecond=0)
            rows.append([
                r.location_id,
                observed_dt,
                r.data_type or "observed",
                float(r.latitude),
                float(r.longitude),
                fetch_dt,
                ingest_dt,
                written_dt,
                r.source or "open_meteo",
                _uint(r.interval_seconds, 900),
                float(r.temperature_2m) if r.temperature_2m is not None else None,
                _opt_uint8(r.relative_humidity_2m),
                float(r.precipitation) if r.precipitation is not None else None,
                float(r.rain) if r.rain is not None else None,
                float(r.snowfall) if r.snowfall is not None else None,
                float(r.wind_speed_10m) if r.wind_speed_10m is not None else None,
                _opt_uint16(r.wind_direction_10m),
                float(r.wind_gusts_10m) if r.wind_gusts_10m is not None else None,
                float(r.visibility) if r.visibility is not None else None,
                _opt_uint16(r.weather_code),
            ])
        return rows

    def _delta_rows(self, records: list[DeltaRecord]) -> list[list[Any]]:
        now_dt = datetime.now(timezone.utc)
        rows: list[list[Any]] = []
        for r in records:
            ingest_dt = _req_dt(r.ingest_ts, now_dt)
            written_dt = _req_dt(r.written_ts, now_dt)
            event_dt = _req_dt(r.event_ts, ingest_dt)
            gap_s = _uint(r.gap_seconds)
            if gap_s > 0:
                window_start = datetime.fromtimestamp(
                    max(0.0, event_dt.timestamp() - gap_s), tz=timezone.utc
                )
            else:
                window_start = event_dt
            rows.append([
                r.system_id,
                r.station_id,
                window_start,
                event_dt,
                _uint(r.return_delta),
                _uint(r.rent_delta),
                int(r.return_delta) - int(r.rent_delta),
                float(r.bikes_before + r.bikes_after) / 2.0,
                written_dt,
            ])
        return rows

    def _alert_rows(self, records: list[AlertRecord]) -> list[list[Any]]:
        now_dt = datetime.now(timezone.utc)
        rows: list[list[Any]] = []
        for r in records:
            ts_dt = _req_dt(r.updated_at, now_dt)
            try:
                details = json.loads(r.details) if r.details else {}
            except (TypeError, ValueError):
                details = {}
            msg = str(details.get("message") or f"{r.alert_type} ({'active' if r.is_active == 1 else 'resolved'})")
            metric_value = float(details.get("metric_value") or 0.0)
            threshold = float(details.get("threshold") or 0.0)
            alert_uuid = uuid.uuid5(uuid.NAMESPACE_DNS, f"{r.alert_id}:{r.is_active}:{r.updated_at}")
            rows.append([
                alert_uuid,
                r.system_id,
                ts_dt,
                r.station_id,
                r.alert_type,
                r.severity,
                metric_value,
                threshold,
                msg,
                0 if r.is_active == 1 else 1,
            ])
        return rows

    def _station_info_rows(self, records: list[StationInfoRecord]) -> list[list[Any]]:
        now_dt = datetime.now(timezone.utc)
        rows: list[list[Any]] = []
        for r in records:
            updated_dt = _req_dt(r.updated_at, now_dt)
            rows.append([
                r.system_id,
                r.station_id,
                r.name,
                r.short_name,
                float(r.lat),
                float(r.lon),
                _opt_uint16(r.capacity),
                r.region_id,
                r.operator or "",
                r.h3_cell,
                _uint8_bool(r.is_virtual),
                _uint8_bool(r.is_charging),
                r.extra or "{}",
                r.source_version,
                updated_dt,
            ])
        return rows

    def write_station_status_rt(
        self,
        records: list[StationStatusRtRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        if not records:
            return None
        stats = stamp_written_ts(records, "station_status_rt")
        rows = self._status_rows(records)
        self._insert_rows("station_status_rt", STATION_STATUS_COLUMNS, rows, batch_id)
        if self.full_tables:
            self._insert_rows("station_latest", STATION_STATUS_COLUMNS, rows, batch_id)
        _log_stats(stats, batch_id)
        return stats

    def write_weather_latest(
        self,
        records: list[WeatherRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        if not records:
            return None
        stats = stamp_written_ts(records, "weather_latest")
        self._insert_rows("weather_latest", WEATHER_LATEST_COLUMNS, self._weather_rows(records), batch_id)
        _log_stats(stats, batch_id)
        return stats

    def write_deltas(
        self,
        records: list[DeltaRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        if not records or not self.full_tables:
            return None
        stats = stamp_written_ts(records, "station_flow_rt")
        # Only push genuine non-rebalance rent/return flows into station_flow_rt
        genuine = [
            r for r in records
            if r.is_rebalance == 0 and (r.rent_delta > 0 or r.return_delta > 0)
        ]
        if not genuine:
            return stats

        self._insert_rows("station_flow_rt", STATION_FLOW_RT_COLUMNS, self._delta_rows(genuine), batch_id)
        _log_stats(stats, batch_id)
        return stats

    def write_alerts(
        self,
        records: list[AlertRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        if not records or not self.full_tables:
            return None
        stats = stamp_written_ts(records, "alerts_log")
        self._insert_rows("alerts_log", ALERTS_LOG_COLUMNS, self._alert_rows(records), batch_id)
        _log_stats(stats, batch_id)
        return stats

    def write_station_info(
        self,
        records: list[StationInfoRecord],
        batch_id: Optional[int] = None,
    ) -> Optional[LatencyStats]:
        if not records or not self.full_tables:
            return None
        stats = stamp_written_ts(records, "dim_station")
        self._insert_rows("dim_station", DIM_STATION_COLUMNS, self._station_info_rows(records), batch_id)
        _log_stats(stats, batch_id)
        return stats

    def close(self) -> None:
        with self._lock:
            if self._client is not None and hasattr(self._client, "close"):
                self._client.close()
                self._client = None
