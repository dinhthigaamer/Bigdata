"""Data models, state records, and pure parsing/validation helpers for Layer 3."""
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
import math
from typing import Any, Optional

CARGO_VEHICLE_TYPE_IDS = {"14", "cargo_bicycle"}


@dataclass
class StationState:
    """Persisted per-station state across Spark Structured Streaming micro-batches."""

    system_id: str
    station_id: str
    prev_bikes: Optional[int] = None
    prev_disabled: int = 0
    prev_docks: Optional[int] = 0
    prev_docks_disabled: int = 0
    prev_ebikes: Optional[int] = None
    prev_cargo_bikes: Optional[int] = None
    prev_is_installed: bool = True
    prev_is_renting: bool = True
    prev_is_returning: bool = True
    prev_event_ts: Optional[str] = None
    prev_snapshot_ts: Optional[str] = None
    empty_streak: int = 0
    full_streak: int = 0
    active_alerts: dict[str, str] = field(default_factory=dict)
    last_alert_ts: Optional[str] = None
    last_seen_utc: Optional[str] = None
    is_virtual: bool = False
    operator: Optional[str] = None
    h3_cell: Optional[str] = None
    recent_bikes: list[int] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "StationState":
        raw_prev_docks = data.get("prev_docks", 0)
        return cls(
            system_id=str(data["system_id"]),
            station_id=str(data["station_id"]),
            prev_bikes=data.get("prev_bikes"),
            prev_disabled=int(data.get("prev_disabled", 0)),
            prev_docks=int(raw_prev_docks) if raw_prev_docks is not None else None,
            prev_docks_disabled=int(data.get("prev_docks_disabled", 0)),
            prev_ebikes=data.get("prev_ebikes"),
            prev_cargo_bikes=data.get("prev_cargo_bikes"),
            prev_is_installed=bool(data.get("prev_is_installed", True)),
            prev_is_renting=bool(data.get("prev_is_renting", True)),
            prev_is_returning=bool(data.get("prev_is_returning", True)),
            prev_event_ts=data.get("prev_event_ts"),
            prev_snapshot_ts=data.get("prev_snapshot_ts"),
            empty_streak=int(data.get("empty_streak", 0)),
            full_streak=int(data.get("full_streak", 0)),
            active_alerts=dict(data.get("active_alerts") or {}),
            last_alert_ts=data.get("last_alert_ts"),
            last_seen_utc=data.get("last_seen_utc"),
            is_virtual=bool(data.get("is_virtual", False)),
            operator=data.get("operator"),
            h3_cell=data.get("h3_cell"),
            recent_bikes=[int(x) for x in (data.get("recent_bikes") or [])],
        )


def _clone_state(state: StationState) -> StationState:
    """Shallow-clone a StationState with independent mutable copies for 2-phase commit."""
    return replace(
        state,
        active_alerts=dict(state.active_alerts),
        recent_bikes=list(state.recent_bikes),
    )


@dataclass
class StationStatusRtRecord:
    """Per-cycle station status record matching bikeshare.station_status_rt (ML Module)."""

    system_id: str
    station_id: str
    snapshot_ts: str
    last_reported: Optional[str]
    event_ts: str
    ingest_ts: str
    num_bikes_available: int
    num_bikes_disabled: int
    num_docks_available: Optional[int]
    num_docks_disabled: int
    num_ebikes_available: Optional[int]
    num_cargo_bikes: int
    capacity: Optional[int]
    is_installed: int
    is_renting: int
    is_returning: int
    source_version: str
    version: int
    written_ts: Optional[str] = None
    vehicle_types_available: dict[str, int] = field(default_factory=dict)
    operator: Optional[str] = None
    h3_cell: Optional[str] = None
    is_virtual: int = 0
    low_battery_count: Optional[int] = None
    low_battery_ratio: Optional[float] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class DeltaRecord:
    """Delta flow record matching bikeshare.rt_station_delta schema."""

    system_id: str
    station_id: str
    event_ts: str
    ingest_ts: str
    bikes_before: int
    bikes_after: int
    raw_delta: int
    rent_delta: int
    return_delta: int
    cargo_delta: int
    is_rebalance: int
    gap_seconds: int
    version: int
    written_ts: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class AlertRecord:
    """Station alert record matching bikeshare.rt_station_alert (Grafana + Telegram)."""

    alert_id: str
    system_id: str
    station_id: str
    alert_type: str
    severity: str
    is_active: int
    started_at: str
    updated_at: str
    details: str
    version: int
    ingest_ts: Optional[str] = None
    written_ts: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CycleMetricsRecord:
    """Per-cycle monitoring summary emitted after each station_status micro-batch."""

    batch_id: Optional[int]
    emitted_at: str
    input_rows: int = 0
    valid_rows: int = 0
    reporting_stations: int = 0
    known_stations: int = 0
    reporting_ratio: float = 0.0
    silent_stations: int = 0
    missing_data_dropped: int = 0
    dup_or_stale_skipped: int = 0
    deltas_emitted: int = 0
    rebalance_filtered: int = 0
    alerts_emitted: int = 0
    e2e_latency_p50_ms: Optional[int] = None
    e2e_latency_p95_ms: Optional[int] = None
    e2e_latency_max_ms: Optional[int] = None
    systems: dict[str, dict[str, int]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize as 4-group structured JSON for readable logs and downstream dashboards."""
        return {
            "batch_id": self.batch_id,
            "emitted_at": self.emitted_at,
            "coverage": {
                "reporting_stations": self.reporting_stations,
                "known_stations": self.known_stations,
                "reporting_ratio": round(self.reporting_ratio, 4),
                "silent_stations": self.silent_stations,
                "by_system": self.systems,
            },
            "quality": {
                "input_rows": self.input_rows,
                "valid_rows": self.valid_rows,
                "missing_data_dropped": self.missing_data_dropped,
                "dup_or_stale_skipped": self.dup_or_stale_skipped,
            },
            "processing": {
                "deltas_emitted": self.deltas_emitted,
                "rebalance_filtered": self.rebalance_filtered,
                "alerts_emitted": self.alerts_emitted,
            },
            "latency_ms": {
                "p50": self.e2e_latency_p50_ms,
                "p95": self.e2e_latency_p95_ms,
                "max": self.e2e_latency_max_ms,
            },
        }

    def to_flat_dict(self) -> dict[str, Any]:
        """Flat representation of per-cycle metrics for tabular consumers."""
        return asdict(self)

    def format_log(self) -> str:
        batch_part = f"[Batch #{self.batch_id}] " if self.batch_id is not None else ""
        lat_part = (
            f"p50={self.e2e_latency_p50_ms}ms p95={self.e2e_latency_p95_ms}ms max={self.e2e_latency_max_ms}ms"
            if self.e2e_latency_p50_ms is not None
            else "N/A"
        )
        return (
            f"[Metrics]{batch_part}"
            f"[Coverage] reporting={self.reporting_stations}/{self.known_stations} ({self.reporting_ratio:.1%}) silent={self.silent_stations} | "
            f"[Quality] input={self.input_rows} valid={self.valid_rows} missing_dropped={self.missing_data_dropped} dup_stale={self.dup_or_stale_skipped} | "
            f"[Processing] deltas={self.deltas_emitted} rebalance={self.rebalance_filtered} alerts={self.alerts_emitted} | "
            f"[Latency] {lat_part}"
        )


@dataclass
class StatusBatchResult:
    """Combined outputs produced by processing one station_status micro-batch."""

    status_rt: list[StationStatusRtRecord]
    deltas: list[DeltaRecord]
    alerts: list[AlertRecord]
    metrics: Optional[CycleMetricsRecord] = None
    missing_data_dropped: int = 0
    dup_or_stale_skipped: int = 0


@dataclass
class StationInfoRecord:
    """Station metadata record matching bikeshare.rt_station_info schema."""

    system_id: str
    station_id: str
    name: str
    short_name: Optional[str]
    lat: float
    lon: float
    capacity: Optional[int]
    region_id: Optional[str]
    is_charging: int
    source_version: str
    updated_at: str
    version: int
    ingest_ts: str = ""
    written_ts: Optional[str] = None
    extra: str = "{}"
    operator: Optional[str] = None
    h3_cell: Optional[str] = None
    is_virtual: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "StationInfoRecord":
        return cls(
            system_id=str(data["system_id"]),
            station_id=str(data["station_id"]),
            name=str(data["name"]),
            short_name=data.get("short_name"),
            lat=float(data["lat"]),
            lon=float(data["lon"]),
            capacity=int(data["capacity"]) if data.get("capacity") is not None else None,
            region_id=data.get("region_id"),
            is_charging=int(data.get("is_charging", 0)),
            source_version=str(data.get("source_version", "")),
            updated_at=str(data["updated_at"]),
            version=int(data.get("version", 0)),
            ingest_ts=str(data.get("ingest_ts") or data["updated_at"]),
            written_ts=data.get("written_ts"),
            extra=str(data.get("extra") or "{}"),
            operator=data.get("operator"),
            h3_cell=data.get("h3_cell"),
            is_virtual=1 if bool(data.get("is_virtual", False)) else 0,
        )


@dataclass
class WeatherRecord:
    """Observed weather record matching bikeshare.weather_latest schema."""

    location_id: str
    latitude: float
    longitude: float
    observed_at: str
    fetch_time: str
    temperature_2m: Optional[float]
    relative_humidity_2m: Optional[int]
    precipitation: Optional[float]
    rain: Optional[float]
    snowfall: Optional[float]
    wind_speed_10m: Optional[float]
    wind_direction_10m: Optional[int]
    wind_gusts_10m: Optional[float]
    visibility: Optional[float]
    weather_code: Optional[int]
    version: int
    ingest_ts: str = ""
    written_ts: Optional[str] = None
    data_type: str = "observed"
    source: str = "open_meteo"
    interval_seconds: int = 900

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WeatherRecord":
        return cls(
            location_id=str(data["location_id"]),
            latitude=float(data["latitude"]),
            longitude=float(data["longitude"]),
            observed_at=str(data["observed_at"]),
            fetch_time=str(data["fetch_time"]),
            temperature_2m=float(data["temperature_2m"]) if data.get("temperature_2m") is not None else None,
            relative_humidity_2m=(
                int(data["relative_humidity_2m"])
                if data.get("relative_humidity_2m") is not None
                else None
            ),
            precipitation=float(data["precipitation"]) if data.get("precipitation") is not None else None,
            rain=float(data["rain"]) if data.get("rain") is not None else None,
            snowfall=float(data["snowfall"]) if data.get("snowfall") is not None else None,
            wind_speed_10m=float(data["wind_speed_10m"]) if data.get("wind_speed_10m") is not None else None,
            wind_direction_10m=(
                int(data["wind_direction_10m"])
                if data.get("wind_direction_10m") is not None
                else None
            ),
            wind_gusts_10m=float(data["wind_gusts_10m"]) if data.get("wind_gusts_10m") is not None else None,
            visibility=float(data["visibility"]) if data.get("visibility") is not None else None,
            weather_code=int(data["weather_code"]) if data.get("weather_code") is not None else None,
            version=int(data.get("version", 0)),
            ingest_ts=str(data.get("ingest_ts") or data["fetch_time"]),
            written_ts=data.get("written_ts"),
            data_type=str(data.get("data_type") or "observed"),
            source=str(data.get("source") or "open_meteo"),
            interval_seconds=int(data.get("interval_seconds", 900)),
        )


def _parse_dt(value: Any) -> Optional[datetime]:
    """Parse datetime or ISO-8601 string into timezone-aware UTC datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return None


def _safe_nonneg_int(value: Any) -> Optional[int]:
    """Parse a non-negative integer while rejecting booleans, NaN, and malformed inputs."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        iv = int(value)
        return iv if value == iv and iv >= 0 else None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            iv = int(text)
        except ValueError:
            return None
        return iv if iv >= 0 else None
    return None


def _safe_opt_nonneg_int(value: Any, default: int = 0) -> tuple[Optional[int], bool]:
    """Parse optional non-negative int; returns (value, is_valid)."""
    if value is None:
        return default, True
    parsed = _safe_nonneg_int(value)
    if parsed is None:
        return None, False
    return parsed, True


def _safe_opt_int(value: Any) -> Optional[int]:
    """Parse optional integer (nullable weather fields); returns None on invalid input."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) else None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            return None
    return None


def _safe_opt_float(value: Any) -> Optional[float]:
    """Parse finite float; returns None on invalid/NaN/Inf input."""
    if value is None or isinstance(value, bool):
        return None
    try:
        fv = float(value)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def _safe_coord(value: Any, min_val: float, max_val: float) -> Optional[float]:
    """Validate geographic coordinate bounds."""
    fv = _safe_opt_float(value)
    if fv is None or fv < min_val or fv > max_val:
        return None
    return fv


def _format_iso(dt: datetime) -> str:
    """Format UTC datetime to ClickHouse DateTime64(3, 'UTC') compatible string."""
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _format_utc_readable(dt: datetime) -> str:
    """Format UTC datetime for human-readable Telegram notifications."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _extract_cargo_bikes(vehicle_types: Any) -> int:
    """Sum available cargo bikes from GBFS vehicle_types_available list."""
    if not vehicle_types:
        return 0
    total = 0
    for item in vehicle_types:
        if isinstance(item, dict):
            vt_id = item.get("vehicle_type_id")
            count = item.get("count", 0)
        else:
            vt_id = getattr(item, "vehicle_type_id", None)
            count = getattr(item, "count", 0)
        if vt_id is not None and str(vt_id) in CARGO_VEHICLE_TYPE_IDS:
            total += _safe_nonneg_int(count) or 0
    return total


def _extract_vehicle_types_map(vehicle_types: Any) -> dict[str, int]:
    """Convert GBFS vehicle_types_available list into ClickHouse Map(String, UInt16)."""
    if not vehicle_types:
        return {}
    out: dict[str, int] = {}
    for item in vehicle_types:
        if isinstance(item, dict):
            vt_id = item.get("vehicle_type_id")
            count = item.get("count", 0)
        else:
            vt_id = getattr(item, "vehicle_type_id", None)
            count = getattr(item, "count", 0)
        if vt_id is not None:
            key = str(vt_id)
            safe_count = _safe_nonneg_int(count) or 0
            out[key] = min(65535, out.get(key, 0) + safe_count)
    return out


def _extract_battery_pct(extra: Any) -> Optional[float]:
    """Extract battery percentage from station extra metadata when present."""
    if not isinstance(extra, dict):
        return None
    for key in ("battery_pct", "min_battery_pct"):
        raw = extra.get(key)
        if raw is not None and str(raw).strip() != "":
            try:
                return float(raw)
            except (TypeError, ValueError):
                continue
    return None
