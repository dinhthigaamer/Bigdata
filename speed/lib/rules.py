"""Delta flow, rebalance noise filtering, and station alert evaluation rules for Layer 3."""
from datetime import datetime
import html
import json
import statistics
from typing import Any, Optional

from speed.lib.config import AlertsConfig, DeltaConfig
from speed.lib.models import (
    AlertRecord,
    DeltaRecord,
    StationState,
    _extract_battery_pct,
    _format_iso,
    _format_utc_readable,
    _parse_dt,
)

ALERT_TITLES = {
    "EMPTY": ("🚲", "Cảnh báo cạn xe (EMPTY)"),
    "FULL": ("🅿️", "Cảnh báo đầy bãi (FULL)"),
    "DISCONNECTED": ("📡", "Cảnh báo mất kết nối (DISCONNECTED)"),
    "LOW_BATTERY": ("🔋", "Cảnh báo pin yếu (LOW_BATTERY)"),
}


def build_telegram_html(
    system_id: str,
    station_id: str,
    alert_type: str,
    is_active: int,
    event_ts: datetime,
    bikes: int,
    docks: Optional[int],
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
    docks_str = "N/A" if docks is None else str(docks)
    lines.extend([
        f"Mã trạm: <code>{html.escape(station_id)}</code>",
        f"Trạng thái: {html.escape(summary_text)}",
        f"Số xe còn: <b>{bikes}</b> | Chỗ trống: <b>{docks_str}</b>",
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
    docks: Optional[int],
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
    prev_docks_val = state.prev_docks if state.prev_docks is not None else 0
    docks_val = docks if docks is not None else 0
    prev_cap = state.prev_bikes + state.prev_disabled + prev_docks_val + state.prev_docks_disabled
    curr_cap = bikes + disabled + docks_val + docks_disabled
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
            and raw_delta >= max(6, int(round(delta_cfg.rebalance_ratio * prev_docks_val)))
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
    docks: Optional[int],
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


def _build_silent_disconnect_alert(
    state: StationState,
    started_at: str,
    event_ts: datetime,
    ingest_ts: datetime,
    gap_seconds: int,
    alerts_cfg: AlertsConfig,
    station_name: Optional[str] = None,
) -> AlertRecord:
    """Construct a DISCONNECTED AlertRecord for a silent station exceeding the timeout."""
    msg = f"Trạm ngừng gửi bản tin quá {alerts_cfg.disconnected_seconds}s ({gap_seconds}s)"
    return _make_alert_record(
        system_id=state.system_id,
        station_id=state.station_id,
        alert_type="DISCONNECTED",
        severity="critical",
        is_active=1,
        started_at=started_at,
        event_ts=event_ts,
        bikes=state.prev_bikes or 0,
        docks=state.prev_docks,
        ebikes=state.prev_ebikes,
        message=msg,
        station_name=station_name,
        gap_seconds=gap_seconds,
        ingest_ts=ingest_ts,
        metric_value=float(gap_seconds),
        threshold=float(alerts_cfg.disconnected_seconds),
    )


def _evaluate_station_alerts(
    state: StationState,
    event_ts: datetime,
    snapshot_ts: datetime,
    last_reported: Optional[datetime],
    bikes: int,
    docks: Optional[int],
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
    is_virtual: bool = False,
) -> list[AlertRecord]:
    """Update station alert streaks/flags, emit resolved events, and enforce per-station cooldown."""
    emitted: list[AlertRecord] = []
    if not is_installed or (not is_virtual and curr_cap == 0):
        state.empty_streak = 0
        state.full_streak = 0
        return emitted

    # 1. EMPTY (bikes <= empty_threshold for consecutive_cycles)
    if is_renting and bikes <= alerts_cfg.empty_threshold:
        state.empty_streak += 1
    else:
        state.empty_streak = 0

    # 2. FULL (docks <= full_threshold for consecutive_cycles; disabled for virtual stations)
    if (
        not is_virtual
        and docks is not None
        and is_returning
        and docks <= alerts_cfg.full_threshold
    ):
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
    # Virtual stations report low battery via low_battery_count/ratio columns rather than alerts_log.
    if is_virtual:
        battery_pct = None
        is_low_battery = False
    else:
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

    if is_virtual and (
        len(state.recent_bikes) < 3
        or statistics.median(state.recent_bikes) < alerts_cfg.virtual_min_typical_bikes
    ):
        return emitted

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
                "metric_value": float(docks if docks is not None else 0),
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
