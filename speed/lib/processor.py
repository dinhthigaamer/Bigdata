"""Stateful Layer 3 processor for ΔBikes calculation, rebalance filtering, and station alerts."""
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import html
import json
import os
from pathlib import Path
import threading
from typing import Any, Optional, Union

from speed.lib.config import AlertsConfig, DeltaConfig, SpeedConfig

ALERT_TITLES = {
    
    "EMPTY": ("🚲", "Cảnh báo cạn xe (EMPTY)"),
    "FULL": ("🅿️", "Cảnh báo đầy bãi (FULL)"),
    "DISCONNECTED": ("📡", "Cảnh báo mất kết nối (DISCONNECTED)"),
    "LOW_BATTERY": ("🔋", "Cảnh báo pin yếu (LOW_BATTERY)"),
}

CARGO_VEHICLE_TYPE_IDS = {"14", "cargo_bicycle"}


@dataclass
class StationState:
    """Persisted per-station state across Spark Structured Streaming micro-batches."""

    system_id: str
    station_id: str
    prev_bikes: Optional[int] = None
    prev_disabled: int = 0
    prev_docks: int = 0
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

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "StationState":
        return cls(
            system_id=str(data["system_id"]),
            station_id=str(data["station_id"]),
            prev_bikes=data.get("prev_bikes"),
            prev_disabled=int(data.get("prev_disabled", 0)),
            prev_docks=int(data.get("prev_docks", 0)),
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
    num_docks_available: int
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
class StatusBatchResult:
    """Combined outputs produced by processing one station_status micro-batch."""

    status_rt: list[StationStatusRtRecord]
    deltas: list[DeltaRecord]
    alerts: list[AlertRecord]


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
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return None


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
            total += int(count or 0)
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
            out[key] = min(65535, out.get(key, 0) + max(0, int(count or 0)))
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


def build_telegram_html(
    system_id: str,
    station_id: str,
    alert_type: str,
    is_active: int,
    event_ts: datetime,
    bikes: int,
    docks: int,
    ebikes: Optional[int],
    summary_text: str,
    consecutive_cycles: Optional[int] = None,
    gap_seconds: Optional[int] = None,
    battery_pct: Optional[float] = None,
    station_name: Optional[str] = None,
) -> str:
    """Build HTML-escaped Telegram message ready for Bot API parse_mode='HTML'."""
    emoji, title = ALERT_TITLES.get(alert_type, ("⚠️", f"Cảnh báo ({alert_type})"))
    if is_active == 0:
        header = f"✅ <b>Đã hồi phục ({html.escape(alert_type)})</b>"
    else:
        header = f"{emoji} <b>{html.escape(title)}</b>"

    lines = [
        header,
        f"Hệ thống: <code>{html.escape(system_id)}</code>",
    ]
    if station_name:
        lines.append(f"Tên trạm: <b>{html.escape(station_name)}</b>")
    lines.extend([
        f"Mã trạm: <code>{html.escape(station_id)}</code>",
        f"Trạng thái: {html.escape(summary_text)}",
        f"Số xe còn: <b>{bikes}</b> | Chỗ trống: <b>{docks}</b>",
    ])
    if ebikes is not None:
        lines.append(f"Xe điện khả dụng: <b>{ebikes}</b>")
    if consecutive_cycles is not None and consecutive_cycles > 0:
        lines.append(f"Chu kỳ liên tiếp: {consecutive_cycles}")
    if gap_seconds is not None:
        lines.append(f"Thời gian gián đoạn: {gap_seconds}s")
    if battery_pct is not None:
        lines.append(f"Mức pin thấp nhất: <b>{battery_pct:.1f}%</b>")
    lines.append(f"Thời gian: {_format_utc_readable(event_ts)}")
    return "\n".join(lines)


def _compute_delta_record(
    state: StationState,
    event_ts: datetime,
    ingest_ts: datetime,
    bikes: int,
    disabled: int,
    docks: int,
    docks_disabled: int,
    cargo_bikes: int,
    is_installed: bool,
    is_renting: bool,
    is_returning: bool,
    delta_cfg: DeltaConfig,
) -> Optional[DeltaRecord]:
    """Calculate ΔBikes = Bikes(t) - Bikes(t-1) and apply 3-tier noise filtering."""
    if state.prev_bikes is None or state.prev_event_ts is None:
        return None

    prev_dt = _parse_dt(state.prev_event_ts)
    if prev_dt is None:
        return None

    raw_delta = bikes - state.prev_bikes
    if raw_delta == 0:
        return None

    disabled_delta = disabled - state.prev_disabled
    gap_seconds = max(0, int((event_ts - prev_dt).total_seconds()))
    prev_cap = state.prev_bikes + state.prev_disabled + state.prev_docks + state.prev_docks_disabled
    curr_cap = bikes + disabled + docks + docks_disabled
    cargo_delta = (cargo_bikes - state.prev_cargo_bikes) if state.prev_cargo_bikes is not None else 0

    is_rebalance = 0
    rent_delta = 0
    return_delta = 0

    # Tier 1: Station closed/offline, long gap, or physical dock lock/unlock shift (available <-> disabled)
    inactive_or_gap = (
        not is_installed
        or not state.prev_is_installed
        or (not is_renting and not is_returning)
        or (not state.prev_is_renting and not state.prev_is_returning)
        or prev_cap == 0
        or curr_cap == 0
        or gap_seconds > delta_cfg.max_gap_seconds
        or (raw_delta + disabled_delta == 0)
    )

    if not inactive_or_gap:
        # Tier 2: Rebalance truck detection (|Δ| > threshold, or >=50% swing on full/empty station)
        exceeds_abs = abs(raw_delta) > delta_cfg.rebalance_threshold
        full_drop_half = (
            prev_cap > 0
            and (state.prev_bikes / prev_cap) >= 0.70
            and raw_delta <= -max(6, int(round(delta_cfg.rebalance_ratio * state.prev_bikes)))
        )
        empty_gain_half = (
            prev_cap > 0
            and (state.prev_bikes / prev_cap) <= 0.30
            and raw_delta >= max(6, int(round(delta_cfg.rebalance_ratio * state.prev_docks)))
        )

        if (exceeds_abs or full_drop_half or empty_gain_half) and gap_seconds <= 300:
            is_rebalance = 1
        else:
            # Tier 3: Genuine rider rental or return
            rent_delta = max(-raw_delta, 0)
            return_delta = max(raw_delta, 0)

    return DeltaRecord(
        system_id=state.system_id,
        station_id=state.station_id,
        event_ts=_format_iso(event_ts),
        ingest_ts=_format_iso(ingest_ts),
        bikes_before=state.prev_bikes,
        bikes_after=bikes,
        raw_delta=raw_delta,
        rent_delta=rent_delta,
        return_delta=return_delta,
        cargo_delta=cargo_delta,
        is_rebalance=is_rebalance,
        gap_seconds=gap_seconds,
        version=int(ingest_ts.timestamp() * 1000),
    )


def _make_alert_record(
    system_id: str,
    station_id: str,
    alert_type: str,
    severity: str,
    is_active: int,
    started_at: str,
    event_ts: datetime,
    bikes: int,
    docks: int,
    ebikes: Optional[int],
    message: str,
    station_name: Optional[str] = None,
    consecutive_cycles: Optional[int] = None,
    gap_seconds: Optional[int] = None,
    battery_pct: Optional[float] = None,
    ingest_ts: Optional[datetime] = None,
    metric_value: float = 0.0,
    threshold: float = 0.0,
) -> AlertRecord:
    """Construct an AlertRecord matching bikeshare/bigdata alert schemas with Telegram HTML."""
    event_iso = _format_iso(event_ts)
    ingest_iso = _format_iso(ingest_ts or event_ts)
    details_obj = {
        "station_name": station_name,
        "bikes_available": bikes,
        "docks_available": docks,
        "ebikes_available": ebikes,
        "consecutive_cycles": consecutive_cycles,
        "gap_seconds": gap_seconds,
        "battery_pct": battery_pct,
        "metric_value": float(metric_value),
        "threshold": float(threshold),
        "message": message,
        "telegram_html": build_telegram_html(
            system_id=system_id,
            station_id=station_id,
            alert_type=alert_type,
            is_active=is_active,
            event_ts=event_ts,
            bikes=bikes,
            docks=docks,
            ebikes=ebikes,
            summary_text=message,
            consecutive_cycles=consecutive_cycles if is_active == 1 else None,
            gap_seconds=gap_seconds if is_active == 1 else None,
            battery_pct=battery_pct if is_active == 1 else None,
            station_name=station_name,
        ),
    }
    return AlertRecord(
        alert_id=f"{system_id}:{station_id}:{alert_type}:{started_at}",
        system_id=system_id,
        station_id=station_id,
        alert_type=alert_type,
        severity=severity,
        is_active=is_active,
        started_at=started_at,
        updated_at=event_iso,
        details=json.dumps(details_obj, ensure_ascii=False),
        version=int(event_ts.timestamp() * 1000),
        ingest_ts=ingest_iso,
    )


def _evaluate_station_alerts(
    state: StationState,
    event_ts: datetime,
    snapshot_ts: datetime,
    last_reported: Optional[datetime],
    bikes: int,
    docks: int,
    ebikes: Optional[int],
    curr_cap: int,
    is_installed: bool,
    is_renting: bool,
    is_returning: bool,
    extra: dict[str, Any],
    alerts_cfg: AlertsConfig,
    station_name: Optional[str] = None,
    ingest_ts: Optional[datetime] = None,
    use_snapshot_alert_ts: bool = False,
) -> list[AlertRecord]:
    """Update station alert streaks/flags, emit resolved events, and enforce per-station cooldown."""
    emitted: list[AlertRecord] = []
    if not is_installed or curr_cap == 0:
        state.empty_streak = 0
        state.full_streak = 0
        return emitted

    # 1. EMPTY (bikes <= empty_threshold for consecutive_cycles)
    if is_renting and bikes <= alerts_cfg.empty_threshold:
        state.empty_streak += 1
    else:
        state.empty_streak = 0

    # 2. FULL (docks <= full_threshold for consecutive_cycles)
    if is_returning and docks <= alerts_cfg.full_threshold:
        state.full_streak += 1
    else:
        state.full_streak = 0

    # 3. DISCONNECTED (last_reported missing or older than disconnected_seconds)
    disconnected_gap: Optional[int] = None
    if last_reported is None:
        disconnected_gap = max(0, int((snapshot_ts - event_ts).total_seconds()))
        is_disconnected = True
    else:
        disconnected_gap = max(0, int((snapshot_ts - last_reported).total_seconds()))
        is_disconnected = disconnected_gap > alerts_cfg.disconnected_seconds

    alert_event_ts = (
        max(event_ts, snapshot_ts)
        if (is_disconnected or use_snapshot_alert_ts)
        else event_ts
    )
    event_iso = _format_iso(alert_event_ts)

    # 4. LOW_BATTERY (battery_pct <= threshold, low_battery flag, or non-charging station e-bike depletion)
    battery_pct = _extract_battery_pct(extra)
    explicit_low_bat = str(extra.get("low_battery", "")).lower() in ("true", "1")
    is_charging = str(extra.get("is_charging", "false")).lower() == "true"
    ebike_depleted = (
        not is_charging
        and ebikes is not None
        and ebikes == 0
        and state.prev_ebikes is not None
        and state.prev_ebikes > 0
    )
    is_low_battery = (
        (battery_pct is not None and battery_pct <= alerts_cfg.low_battery_threshold)
        or explicit_low_bat
        or ebike_depleted
    )

    conditions: dict[str, tuple[bool, str, dict[str, Any]]] = {
        "DISCONNECTED": (
            is_disconnected,
            "critical",
            {
                "message": (
                    f"Trạm mất kết nối quá {alerts_cfg.disconnected_seconds}s "
                    f"(chênh lệch {disconnected_gap}s)"
                    if last_reported is not None
                    else "Trạm không gửi last_reported (mất kết nối)"
                ),
                "gap_seconds": disconnected_gap,
                "consecutive_cycles": None,
                "battery_pct": None,
                "metric_value": float(disconnected_gap or 0),
                "threshold": float(alerts_cfg.disconnected_seconds),
            },
        ),
        "EMPTY": (
            state.empty_streak >= alerts_cfg.consecutive_cycles,
            "warning",
            {
                "message": (
                    f"Trạm cạn xe (<= {alerts_cfg.empty_threshold} xe "
                    f"liên tục {state.empty_streak} chu kỳ)"
                ),
                "gap_seconds": None,
                "consecutive_cycles": state.empty_streak,
                "battery_pct": None,
                "metric_value": float(bikes),
                "threshold": float(alerts_cfg.empty_threshold),
            },
        ),
        "FULL": (
            state.full_streak >= alerts_cfg.consecutive_cycles,
            "warning",
            {
                "message": (
                    f"Trạm đầy bãi (<= {alerts_cfg.full_threshold} chỗ trống "
                    f"liên tục {state.full_streak} chu kỳ)"
                ),
                "gap_seconds": None,
                "consecutive_cycles": state.full_streak,
                "battery_pct": None,
                "metric_value": float(docks),
                "threshold": float(alerts_cfg.full_threshold),
            },
        ),
        "LOW_BATTERY": (
            is_low_battery,
            "warning",
            {
                "message": (
                    f"Pin trạm/xe yếu ({battery_pct:.1f}% <= {alerts_cfg.low_battery_threshold}%)"
                    if battery_pct is not None
                    else "Cảnh báo pin yếu (xe điện tại trạm không sạc cạn về 0)"
                ),
                "gap_seconds": None,
                "consecutive_cycles": None,
                "battery_pct": battery_pct,
                "metric_value": float(
                    battery_pct if battery_pct is not None else (ebikes or 0)
                ),
                "threshold": float(alerts_cfg.low_battery_threshold),
            },
        ),
    }

    # Emit resolved records when previously active alerts return to normal
    for alert_type in ("DISCONNECTED", "EMPTY", "FULL", "LOW_BATTERY"):
        triggered, severity, meta = conditions[alert_type]
        can_resolve = not triggered
        if alert_type == "LOW_BATTERY" and can_resolve:
            # Do not falsely mark e-bike depletion as resolved while ebikes remains 0
            can_resolve = (battery_pct is not None) or (ebikes is None) or (ebikes > 0)
        if can_resolve and alert_type in state.active_alerts:
            started_at = state.active_alerts.pop(alert_type)
            resolved_msg = f"Trạm đã hết trạng thái {alert_type}"
            emitted.append(
                _make_alert_record(
                    system_id=state.system_id,
                    station_id=state.station_id,
                    alert_type=alert_type,
                    severity=severity,
                    is_active=0,
                    started_at=started_at,
                    event_ts=alert_event_ts,
                    bikes=bikes,
                    docks=docks,
                    ebikes=ebikes,
                    message=resolved_msg,
                    station_name=station_name,
                    consecutive_cycles=meta["consecutive_cycles"],
                    gap_seconds=meta["gap_seconds"],
                    battery_pct=meta["battery_pct"],
                    ingest_ts=ingest_ts,
                    metric_value=meta["metric_value"],
                    threshold=meta["threshold"],
                )
            )

    # Trigger active alerts subject to per-station cooldown
    for alert_type in ("DISCONNECTED", "EMPTY", "FULL", "LOW_BATTERY"):
        triggered, severity, meta = conditions[alert_type]
        if not triggered:
            continue

        last_dt = _parse_dt(state.last_alert_ts)
        cooldown_elapsed = (
            last_dt is None
            or (alert_event_ts - last_dt).total_seconds() >= alerts_cfg.cooldown_seconds
        )
        if not cooldown_elapsed:
            continue

        started_at = state.active_alerts.get(alert_type) or event_iso
        state.active_alerts[alert_type] = started_at
        state.last_alert_ts = event_iso

        emitted.append(
            _make_alert_record(
                system_id=state.system_id,
                station_id=state.station_id,
                alert_type=alert_type,
                severity=severity,
                is_active=1,
                started_at=started_at,
                event_ts=alert_event_ts,
                bikes=bikes,
                docks=docks,
                ebikes=ebikes,
                message=meta["message"],
                station_name=station_name,
                consecutive_cycles=meta["consecutive_cycles"],
                gap_seconds=meta["gap_seconds"],
                battery_pct=meta["battery_pct"],
                ingest_ts=ingest_ts,
                metric_value=meta["metric_value"],
                threshold=meta["threshold"],
            )
        )

    return emitted


class StatefulStationProcessor:
    """Maintains per-station, station_info, and weather_latest state across micro-batches."""

    def __init__(
        self,
        config: Optional[SpeedConfig] = None,
        state_path: Optional[Union[str, Path]] = None,
        alerts_log_path: Optional[Union[str, Path]] = None,
    ) -> None:
        self.config = config or SpeedConfig()
        self.state_path = Path(state_path) if state_path is not None else None
        raw_log_path = alerts_log_path if alerts_log_path is not None else self.config.alerts.log_path
        self.alerts_log_path = Path(raw_log_path) if raw_log_path else None
        self.states: dict[tuple[str, str], StationState] = {}
        self.station_info: dict[tuple[str, str], StationInfoRecord] = {}
        self.weather_latest: dict[str, WeatherRecord] = {}
        self.last_batch_id: Optional[int] = None
        self.last_info_batch_id: Optional[int] = None
        self.last_weather_batch_id: Optional[int] = None
        self._lock = threading.Lock()
        if self.state_path is not None:
            self.load_state(self.state_path)

    def load_state(self, path: Union[str, Path]) -> None:
        """Restore saved per-station, station_info, and weather_latest states if present."""
        target = Path(path)
        if not target.exists():
            return
        payload = json.loads(target.read_text(encoding="utf-8"))
        self.last_batch_id = payload.get("last_batch_id")
        self.last_info_batch_id = payload.get("last_info_batch_id")
        self.last_weather_batch_id = payload.get("last_weather_batch_id")
        self.states = {}
        for item in payload.get("stations", []):
            st = StationState.from_dict(item)
            self.states[(st.system_id, st.station_id)] = st
        self.station_info = {}
        for item in payload.get("station_info", []):
            info = StationInfoRecord.from_dict(item)
            self.station_info[(info.system_id, info.station_id)] = info
        self.weather_latest = {}
        for item in payload.get("weather_latest", []):
            w = WeatherRecord.from_dict(item)
            self.weather_latest[w.location_id] = w

    def _save_state_unlocked(self, path: Optional[Union[str, Path]] = None) -> None:
        target = Path(path) if path is not None else self.state_path
        if target is None:
            return
        target.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "last_batch_id": self.last_batch_id,
            "last_info_batch_id": self.last_info_batch_id,
            "last_weather_batch_id": self.last_weather_batch_id,
            "stations": [st.to_dict() for st in self.states.values()],
            "station_info": [info.to_dict() for info in self.station_info.values()],
            "weather_latest": [w.to_dict() for w in self.weather_latest.values()],
        }
        tmp_path = target.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp_path, target)

    def save_state(self, path: Optional[Union[str, Path]] = None) -> None:
        """Persist station, station_info, and weather states atomically to checkpoint."""
        with self._lock:
            self._save_state_unlocked(path)

    def _append_alerts_log(self, alerts: list[AlertRecord]) -> None:
        """Append emitted alert records as ClickHouse/Grafana/Telegram JSON lines."""
        if not alerts or self.alerts_log_path is None:
            return
        now_iso = _format_iso(datetime.now(timezone.utc))
        self.alerts_log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.alerts_log_path, "a", encoding="utf-8") as f:
            for alert in alerts:
                if alert.written_ts is None:
                    alert.written_ts = now_iso
                f.write(json.dumps(alert.to_dict(), ensure_ascii=False) + "\n")

    def process_station_info_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
    ) -> list[StationInfoRecord]:
        """Process a micro-batch of station_information rows and upsert rt_station_info cache."""
        with self._lock:
            if batch_id is not None and self.last_info_batch_id == batch_id:
                return []

            normalized: list[tuple[str, str, datetime, dict[str, Any]]] = []
            for row in rows:
                system_id = str(row.get("system_id") or "")
                station_id = str(row.get("station_id") or "")
                name = row.get("name")
                updated_dt = _parse_dt(row.get("updated_at")) or _parse_dt(row.get("fetched_at"))
                if not system_id or not station_id or not name or updated_dt is None:
                    continue
                normalized.append((system_id, station_id, updated_dt, row))

            normalized.sort(key=lambda item: (item[0], item[1], item[2]))
            updated_map: dict[tuple[str, str], StationInfoRecord] = {}
            for system_id, station_id, updated_dt, row in normalized:
                key = (system_id, station_id)
                existing = self.station_info.get(key)
                if existing is not None:
                    existing_dt = _parse_dt(existing.updated_at)
                    if existing_dt is not None and updated_dt < existing_dt:
                        continue

                ingest_dt = (
                    _parse_dt(row.get("ingest_ts"))
                    or _parse_dt(row.get("fetched_at"))
                    or updated_dt
                )
                rec = StationInfoRecord(
                    system_id=system_id,
                    station_id=station_id,
                    name=str(row["name"]),
                    short_name=str(row["short_name"]) if row.get("short_name") is not None else None,
                    lat=float(row.get("lat") or 0.0),
                    lon=float(row.get("lon") or 0.0),
                    capacity=int(row["capacity"]) if row.get("capacity") is not None else None,
                    region_id=str(row["region_id"]) if row.get("region_id") is not None else None,
                    is_charging=1 if bool(row.get("is_charging", False)) else 0,
                    source_version=str(row.get("source_version") or ""),
                    updated_at=_format_iso(updated_dt),
                    version=int(updated_dt.timestamp() * 1000),
                    ingest_ts=_format_iso(ingest_dt),
                    extra=json.dumps(row.get("extra") or {}, ensure_ascii=False),
                )
                self.station_info[key] = rec
                updated_map[key] = rec

            if batch_id is not None:
                self.last_info_batch_id = batch_id
            self._save_state_unlocked()
            return list(updated_map.values())

    def process_weather_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
    ) -> list[WeatherRecord]:
        """Process observed Open-Meteo weather rows and update weather_latest per location_id."""
        with self._lock:
            if batch_id is not None and self.last_weather_batch_id == batch_id:
                return []

            normalized: list[tuple[str, datetime, datetime, dict[str, Any]]] = []
            for row in rows:
                data_type = row.get("data_type")
                if data_type is not None and str(data_type) != "observed":
                    continue
                location_id = str(row.get("location_id") or "")
                observed_dt = _parse_dt(row.get("observed_at")) or _parse_dt(row.get("time"))
                if not location_id or observed_dt is None:
                    continue
                fetch_dt = (
                    _parse_dt(row.get("fetch_time"))
                    or _parse_dt(row.get("fetched_at"))
                    or observed_dt
                )
                normalized.append((location_id, observed_dt, fetch_dt, row))

            normalized.sort(key=lambda item: (item[0], item[1], item[2]))
            updated_map: dict[str, WeatherRecord] = {}
            for location_id, observed_dt, fetch_dt, row in normalized:
                existing = self.weather_latest.get(location_id)
                if existing is not None:
                    existing_dt = _parse_dt(existing.observed_at)
                    if existing_dt is not None and observed_dt < existing_dt:
                        continue
                    if existing_dt is not None and observed_dt == existing_dt:
                        existing_fetch = _parse_dt(existing.fetch_time)
                        if existing_fetch is not None and fetch_dt < existing_fetch:
                            continue

                ingest_dt = _parse_dt(row.get("ingest_ts")) or fetch_dt
                # Encode (observed_at, fetch_time) so multiple observed points from one poll remain monotonic
                version = (int(observed_dt.timestamp()) << 32) | (int(fetch_dt.timestamp()) & 0xFFFFFFFF)
                rec = WeatherRecord(
                    location_id=location_id,
                    latitude=float(row.get("latitude") or 0.0),
                    longitude=float(row.get("longitude") or 0.0),
                    observed_at=_format_iso(observed_dt),
                    fetch_time=_format_iso(fetch_dt),
                    temperature_2m=(
                        float(row["temperature_2m"]) if row.get("temperature_2m") is not None else None
                    ),
                    relative_humidity_2m=(
                        int(row["relative_humidity_2m"])
                        if row.get("relative_humidity_2m") is not None
                        else None
                    ),
                    precipitation=(
                        float(row["precipitation"]) if row.get("precipitation") is not None else None
                    ),
                    rain=float(row["rain"]) if row.get("rain") is not None else None,
                    snowfall=float(row["snowfall"]) if row.get("snowfall") is not None else None,
                    wind_speed_10m=(
                        float(row["wind_speed_10m"]) if row.get("wind_speed_10m") is not None else None
                    ),
                    wind_direction_10m=(
                        int(row["wind_direction_10m"])
                        if row.get("wind_direction_10m") is not None
                        else None
                    ),
                    wind_gusts_10m=(
                        float(row["wind_gusts_10m"]) if row.get("wind_gusts_10m") is not None else None
                    ),
                    visibility=float(row["visibility"]) if row.get("visibility") is not None else None,
                    weather_code=int(row["weather_code"]) if row.get("weather_code") is not None else None,
                    version=version,
                    ingest_ts=_format_iso(ingest_dt),
                    data_type=str(row.get("data_type") or "observed"),
                    source=str(row.get("source") or "open_meteo"),
                    interval_seconds=int(row.get("interval") or row.get("interval_seconds") or 900),
                )
                self.weather_latest[location_id] = rec
                updated_map[location_id] = rec

            if batch_id is not None:
                self.last_weather_batch_id = batch_id
            self._save_state_unlocked()
            return list(updated_map.values())

    def process_status_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
    ) -> StatusBatchResult:
        """Process one micro-batch of deduplicated station_status rows (including status_rt)."""
        with self._lock:
            return self._process_status_batch_unlocked(rows, batch_id=batch_id)

    def process_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
    ) -> tuple[list[DeltaRecord], list[AlertRecord]]:
        """Backward-compatible wrapper returning (deltas, alerts)."""
        res = self.process_status_batch(rows, batch_id=batch_id)
        return res.deltas, res.alerts

    def _process_status_batch_unlocked(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
    ) -> StatusBatchResult:
        if batch_id is not None and self.last_batch_id == batch_id:
            return StatusBatchResult([], [], [])

        normalized: list[tuple[str, str, datetime, datetime, dict[str, Any]]] = []
        for row in rows:
            system_id = str(row.get("system_id") or "")
            station_id = str(row.get("station_id") or "")
            snapshot_ts = _parse_dt(row.get("snapshot_ts"))
            last_reported = _parse_dt(row.get("last_reported"))
            event_ts = _parse_dt(row.get("event_ts")) or last_reported or snapshot_ts
            if not system_id or not station_id or event_ts is None:
                continue
            snap_ts = snapshot_ts or event_ts
            normalized.append((system_id, station_id, event_ts, snap_ts, row))

        normalized.sort(key=lambda item: (item[0], item[1], item[2], item[3]))

        status_rt: list[StationStatusRtRecord] = []
        deltas: list[DeltaRecord] = []
        alerts: list[AlertRecord] = []
        seen_keys: set[tuple[str, str]] = set()
        batch_max_event_ts: Optional[datetime] = None
        batch_max_ingest_ts: Optional[datetime] = None

        for system_id, station_id, event_ts, snapshot_ts, row in normalized:
            key = (system_id, station_id)
            seen_keys.add(key)
            if batch_max_event_ts is None or event_ts > batch_max_event_ts:
                batch_max_event_ts = event_ts

            state = self.states.get(key)
            if state is None:
                state = StationState(system_id=system_id, station_id=station_id)
                self.states[key] = state

            prev_dt = _parse_dt(state.prev_event_ts)
            prev_snap_dt = _parse_dt(state.prev_snapshot_ts)
            same_event_newer_snapshot = False
            if prev_dt is not None:
                if event_ts < prev_dt:
                    continue
                if event_ts == prev_dt:
                    if prev_snap_dt is None or snapshot_ts <= prev_snap_dt:
                        continue
                    same_event_newer_snapshot = True

            last_reported = _parse_dt(row.get("last_reported"))
            ingest_ts = (
                _parse_dt(row.get("ingest_ts"))
                or _parse_dt(row.get("fetched_at"))
                or snapshot_ts
            )
            if batch_max_ingest_ts is None or ingest_ts > batch_max_ingest_ts:
                batch_max_ingest_ts = ingest_ts

            bikes = int(row.get("num_bikes_available") or 0)
            disabled = int(row.get("num_bikes_disabled") or 0)
            docks = int(row.get("num_docks_available") or 0)
            docks_disabled = int(row.get("num_docks_disabled") or 0)
            raw_ebikes = row.get("num_ebikes_available")
            ebikes = int(raw_ebikes) if raw_ebikes is not None else None
            vt_raw = row.get("vehicle_types_available")
            cargo_bikes = _extract_cargo_bikes(vt_raw)
            vt_map = _extract_vehicle_types_map(vt_raw)
            is_installed = bool(row.get("is_installed", True))
            is_renting = bool(row.get("is_renting", True))
            is_returning = bool(row.get("is_returning", True))
            extra = dict(row.get("extra") or {})
            info = self.station_info.get(key)
            station_name = info.name if info is not None else None
            if "is_charging" not in extra and info is not None:
                extra["is_charging"] = "true" if info.is_charging else "false"
            curr_cap = bikes + disabled + docks + docks_disabled
            capacity = (
                info.capacity
                if (info is not None and info.capacity is not None)
                else (curr_cap if curr_cap > 0 else None)
            )

            status_rt.append(
                StationStatusRtRecord(
                    system_id=system_id,
                    station_id=station_id,
                    snapshot_ts=_format_iso(snapshot_ts),
                    last_reported=_format_iso(last_reported) if last_reported is not None else None,
                    event_ts=_format_iso(event_ts),
                    ingest_ts=_format_iso(ingest_ts),
                    num_bikes_available=bikes,
                    num_bikes_disabled=disabled,
                    num_docks_available=docks,
                    num_docks_disabled=docks_disabled,
                    num_ebikes_available=ebikes,
                    num_cargo_bikes=cargo_bikes,
                    capacity=capacity,
                    is_installed=1 if is_installed else 0,
                    is_renting=1 if is_renting else 0,
                    is_returning=1 if is_returning else 0,
                    source_version=str(row.get("source_version") or ""),
                    version=int(ingest_ts.timestamp() * 1000),
                    vehicle_types_available=vt_map,
                )
            )

            delta_rec = _compute_delta_record(
                state=state,
                event_ts=event_ts,
                ingest_ts=ingest_ts,
                bikes=bikes,
                disabled=disabled,
                docks=docks,
                docks_disabled=docks_disabled,
                cargo_bikes=cargo_bikes,
                is_installed=is_installed,
                is_renting=is_renting,
                is_returning=is_returning,
                delta_cfg=self.config.delta,
            )
            if delta_rec is not None:
                deltas.append(delta_rec)

            row_alerts = _evaluate_station_alerts(
                state=state,
                event_ts=event_ts,
                snapshot_ts=snapshot_ts,
                last_reported=last_reported,
                bikes=bikes,
                docks=docks,
                ebikes=ebikes,
                curr_cap=curr_cap,
                is_installed=is_installed,
                is_renting=is_renting,
                is_returning=is_returning,
                extra=extra,
                alerts_cfg=self.config.alerts,
                station_name=station_name,
                ingest_ts=ingest_ts,
                use_snapshot_alert_ts=same_event_newer_snapshot,
            )
            alerts.extend(row_alerts)

            state.prev_bikes = bikes
            state.prev_disabled = disabled
            state.prev_docks = docks
            state.prev_docks_disabled = docks_disabled
            state.prev_ebikes = ebikes
            state.prev_cargo_bikes = cargo_bikes
            state.prev_is_installed = is_installed
            state.prev_is_renting = is_renting
            state.prev_is_returning = is_returning
            state.prev_event_ts = _format_iso(event_ts)
            state.prev_snapshot_ts = _format_iso(snapshot_ts)

        # Batch-level scan for stations already in state that stopped sending updates (> disconnected_seconds)
        if batch_max_event_ts is not None:
            for key, state in self.states.items():
                if key in seen_keys or not state.prev_is_installed or state.prev_event_ts is None:
                    continue
                prev_dt = _parse_dt(state.prev_event_ts)
                if prev_dt is None:
                    continue
                gap_seconds = int((batch_max_event_ts - prev_dt).total_seconds())
                if gap_seconds <= self.config.alerts.disconnected_seconds:
                    continue

                last_dt = _parse_dt(state.last_alert_ts)
                cooldown_elapsed = (
                    last_dt is None
                    or (batch_max_event_ts - last_dt).total_seconds() >= self.config.alerts.cooldown_seconds
                )
                if not cooldown_elapsed:
                    continue

                batch_max_iso = _format_iso(batch_max_event_ts)
                started_at = state.active_alerts.get("DISCONNECTED") or batch_max_iso
                state.active_alerts["DISCONNECTED"] = started_at
                state.last_alert_ts = batch_max_iso

                info = self.station_info.get(key)
                station_name = info.name if info is not None else None
                msg = f"Trạm ngừng gửi bản tin quá {self.config.alerts.disconnected_seconds}s ({gap_seconds}s)"
                alerts.append(
                    _make_alert_record(
                        system_id=state.system_id,
                        station_id=state.station_id,
                        alert_type="DISCONNECTED",
                        severity="critical",
                        is_active=1,
                        started_at=started_at,
                        event_ts=batch_max_event_ts,
                        bikes=state.prev_bikes or 0,
                        docks=state.prev_docks,
                        ebikes=state.prev_ebikes,
                        message=msg,
                        station_name=station_name,
                        gap_seconds=gap_seconds,
                        ingest_ts=batch_max_ingest_ts or batch_max_event_ts,
                        metric_value=float(gap_seconds),
                        threshold=float(self.config.alerts.disconnected_seconds),
                    )
                )

        self._append_alerts_log(alerts)
        if batch_id is not None:
            self.last_batch_id = batch_id
        self._save_state_unlocked()
        return StatusBatchResult(status_rt=status_rt, deltas=deltas, alerts=alerts)
