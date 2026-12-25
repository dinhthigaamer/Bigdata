"""Stateful Layer 3 processor for checkpoint persistence, 2-phase commit, and batch orchestration."""
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import statistics
import threading
from typing import Any, Optional, Union

from common.virtual_station import get_operator, is_virtual_station_id
from speed.lib.config import SpeedConfig
from speed.lib.models import (
    CARGO_VEHICLE_TYPE_IDS,
    AlertRecord,
    CycleMetricsRecord,
    DeltaRecord,
    StationInfoRecord,
    StationState,
    StationStatusRtRecord,
    StatusBatchResult,
    WeatherRecord,
    _clone_state,
    _extract_battery_pct,
    _extract_cargo_bikes,
    _extract_vehicle_types_map,
    _format_iso,
    _format_utc_readable,
    _parse_dt,
    _safe_coord,
    _safe_nonneg_int,
    _safe_opt_float,
    _safe_opt_int,
    _safe_opt_nonneg_int,
)
from speed.lib.rules import (
    ALERT_TITLES,
    _build_silent_disconnect_alert,
    _compute_delta_record,
    _evaluate_station_alerts,
    _make_alert_record,
    build_telegram_html,
)

__all__ = [
    "ALERT_TITLES",
    "CARGO_VEHICLE_TYPE_IDS",
    "AlertRecord",
    "CycleMetricsRecord",
    "DeltaRecord",
    "StatefulStationProcessor",
    "StationInfoRecord",
    "StationState",
    "StationStatusRtRecord",
    "StatusBatchResult",
    "WeatherRecord",
    "build_telegram_html",
]

log = logging.getLogger("speed.lib.processor")


class StatefulStationProcessor:
    """Maintains per-station, station_info, and weather_latest state across micro-batches."""

    def __init__(
        self,
        config: Optional[SpeedConfig] = None,
        state_path: Optional[Union[str, Path]] = None,
        alerts_log_path: Optional[Union[str, Path]] = None,
        metrics_log_path: Optional[Union[str, Path]] = None,
    ) -> None:
        self.config = config or SpeedConfig()
        self.state_path = Path(state_path) if state_path is not None else None
        raw_log_path = alerts_log_path if alerts_log_path is not None else self.config.alerts.log_path
        self.alerts_log_path = Path(raw_log_path) if raw_log_path else None
        self.metrics_log_path = Path(metrics_log_path) if metrics_log_path else None
        self.states: dict[tuple[str, str], StationState] = {}
        self.station_info: dict[tuple[str, str], StationInfoRecord] = {}
        self.weather_latest: dict[str, WeatherRecord] = {}
        self.last_batch_id: Optional[int] = None
        self.last_info_batch_id: Optional[int] = None
        self.last_weather_batch_id: Optional[int] = None
        self._pending_status: dict[int, tuple[dict[tuple[str, str], StationState], list[AlertRecord]]] = {}
        self._pending_info: dict[int, dict[tuple[str, str], StationInfoRecord]] = {}
        self._pending_weather: dict[int, dict[str, WeatherRecord]] = {}
        self._pending_watchdog: Optional[tuple[dict[tuple[str, str], StationState], list[AlertRecord]]] = None
        self._lock = threading.Lock()
        if self.state_path is not None:
            self.load_state(self.state_path)

    @staticmethod
    def _backup_path(target: Path) -> Path:
        return target.with_name(target.name + ".bak")

    def _apply_loaded_payload(self, payload: dict[str, Any]) -> None:
        if not isinstance(payload, dict):
            raise ValueError("State payload must be a JSON object")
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

    def load_state(self, path: Union[str, Path]) -> None:
        """Restore saved per-station, station_info, and weather_latest states with .bak fallback."""
        target = Path(path)
        bak_path = self._backup_path(target)
        for candidate in (target, bak_path):
            if not candidate.exists():
                continue
            try:
                payload = json.loads(candidate.read_text(encoding="utf-8"))
                self._apply_loaded_payload(payload)
                if candidate == bak_path:
                    log.warning("Recovered processor state from backup file: %s", bak_path)
                return
            except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                log.warning("Failed to load processor state from %s (%s); checking fallback", candidate, exc)

        if target.exists() or bak_path.exists():
            log.warning(
                "Both %s and %s are unreadable/corrupt; starting processor with empty state",
                target,
                bak_path,
            )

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
        serialized = json.dumps(payload, ensure_ascii=False)
        tmp_path = target.with_name(target.name + ".tmp")
        tmp_path.write_text(serialized, encoding="utf-8")

        if target.exists() and target.stat().st_size > 0:
            try:
                existing_bytes = target.read_bytes()
                bak_path = self._backup_path(target)
                bak_tmp = bak_path.with_name(bak_path.name + ".tmp")
                bak_tmp.write_bytes(existing_bytes)
                os.replace(bak_tmp, bak_path)
            except OSError as exc:
                log.warning("Unable to update state backup for %s: %s", target, exc)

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
        commit: bool = True,
    ) -> list[StationInfoRecord]:
        """Process a micro-batch of station_information rows and upsert rt_station_info cache."""
        with self._lock:
            if (
                batch_id is not None
                and self.last_info_batch_id is not None
                and batch_id <= self.last_info_batch_id
            ):
                return []

            normalized: list[tuple[str, str, datetime, dict[str, Any]]] = []
            for row in rows:
                system_id = str(row.get("system_id") or "")
                station_id = str(row.get("station_id") or "")
                name = row.get("name")
                updated_dt = _parse_dt(row.get("updated_at")) or _parse_dt(row.get("fetched_at"))
                if not system_id or not station_id or not name or updated_dt is None:
                    continue
                lat_raw = row.get("lat")
                lon_raw = row.get("lon")
                lat_val = 0.0 if lat_raw is None else _safe_coord(lat_raw, -90.0, 90.0)
                lon_val = 0.0 if lon_raw is None else _safe_coord(lon_raw, -180.0, 180.0)
                if lat_val is None or lon_val is None:
                    continue
                cap_raw = row.get("capacity")
                cap_val, cap_ok = _safe_opt_nonneg_int(cap_raw, default=0)
                if not cap_ok:
                    continue
                normalized.append(
                    (
                        system_id,
                        station_id,
                        updated_dt,
                        {**row, "_lat": lat_val, "_lon": lon_val, "_cap": None if cap_raw is None else cap_val},
                    )
                )

            normalized.sort(key=lambda item: (item[0], item[1], item[2]))
            updated_map: dict[tuple[str, str], StationInfoRecord] = {}
            for system_id, station_id, updated_dt, row in normalized:
                key = (system_id, station_id)
                existing = updated_map.get(key) or self.station_info.get(key)
                if existing is not None:
                    existing_dt = _parse_dt(existing.updated_at)
                    if existing_dt is not None and updated_dt < existing_dt:
                        continue

                ingest_dt = (
                    _parse_dt(row.get("ingest_ts"))
                    or _parse_dt(row.get("fetched_at"))
                    or updated_dt
                )
                is_virtual = bool(row.get("is_virtual", False)) or is_virtual_station_id(
                    station_id, system_id
                )
                operator = str(row.get("operator") or get_operator(system_id))
                h3_cell = str(row["h3_cell"]) if row.get("h3_cell") is not None else None
                rec = StationInfoRecord(
                    system_id=system_id,
                    station_id=station_id,
                    name=str(row["name"]),
                    short_name=str(row["short_name"]) if row.get("short_name") is not None else None,
                    lat=row["_lat"],
                    lon=row["_lon"],
                    capacity=row["_cap"],
                    region_id=str(row["region_id"]) if row.get("region_id") is not None else None,
                    is_charging=1 if bool(row.get("is_charging", False)) else 0,
                    source_version=str(row.get("source_version") or ""),
                    updated_at=_format_iso(updated_dt),
                    version=int(updated_dt.timestamp() * 1000),
                    ingest_ts=_format_iso(ingest_dt),
                    extra=json.dumps(row.get("extra") or {}, ensure_ascii=False),
                    operator=operator,
                    h3_cell=h3_cell,
                    is_virtual=1 if is_virtual else 0,
                )
                updated_map[key] = rec

            if commit:
                self.station_info.update(updated_map)
                if batch_id is not None and (self.last_info_batch_id is None or batch_id > self.last_info_batch_id):
                    self.last_info_batch_id = batch_id
                self._save_state_unlocked()
            elif batch_id is not None:
                self._pending_info[batch_id] = dict(updated_map)
            return list(updated_map.values())

    def commit_station_info_batch(self, batch_id: int) -> None:
        """Persist staged station_info updates after downstream sinks succeed."""
        with self._lock:
            staged = self._pending_info.pop(batch_id, None)
            if staged is None:
                return
            self.station_info.update(staged)
            if self.last_info_batch_id is None or batch_id > self.last_info_batch_id:
                self.last_info_batch_id = batch_id
            self._save_state_unlocked()

    def process_weather_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
        commit: bool = True,
    ) -> list[WeatherRecord]:
        """Process observed Open-Meteo weather rows and update weather_latest per location_id."""
        with self._lock:
            if (
                batch_id is not None
                and self.last_weather_batch_id is not None
                and batch_id <= self.last_weather_batch_id
            ):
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
                lat_raw = row.get("latitude")
                lon_raw = row.get("longitude")
                lat_val = 0.0 if lat_raw is None else _safe_coord(lat_raw, -90.0, 90.0)
                lon_val = 0.0 if lon_raw is None else _safe_coord(lon_raw, -180.0, 180.0)
                if lat_val is None or lon_val is None:
                    continue
                fetch_dt = (
                    _parse_dt(row.get("fetch_time"))
                    or _parse_dt(row.get("fetched_at"))
                    or observed_dt
                )
                normalized.append((location_id, observed_dt, fetch_dt, {**row, "_lat": lat_val, "_lon": lon_val}))

            normalized.sort(key=lambda item: (item[0], item[1], item[2]))
            updated_map: dict[str, WeatherRecord] = {}
            for location_id, observed_dt, fetch_dt, row in normalized:
                existing = updated_map.get(location_id) or self.weather_latest.get(location_id)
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
                interval_raw = row.get("interval") if row.get("interval") is not None else row.get("interval_seconds")
                interval_val = _safe_nonneg_int(interval_raw) or 900
                rec = WeatherRecord(
                    location_id=location_id,
                    latitude=row["_lat"],
                    longitude=row["_lon"],
                    observed_at=_format_iso(observed_dt),
                    fetch_time=_format_iso(fetch_dt),
                    temperature_2m=_safe_opt_float(row.get("temperature_2m")),
                    relative_humidity_2m=_safe_opt_int(row.get("relative_humidity_2m")),
                    precipitation=_safe_opt_float(row.get("precipitation")),
                    rain=_safe_opt_float(row.get("rain")),
                    snowfall=_safe_opt_float(row.get("snowfall")),
                    wind_speed_10m=_safe_opt_float(row.get("wind_speed_10m")),
                    wind_direction_10m=_safe_opt_int(row.get("wind_direction_10m")),
                    wind_gusts_10m=_safe_opt_float(row.get("wind_gusts_10m")),
                    visibility=_safe_opt_float(row.get("visibility")),
                    weather_code=_safe_opt_int(row.get("weather_code")),
                    version=version,
                    ingest_ts=_format_iso(ingest_dt),
                    data_type=str(row.get("data_type") or "observed"),
                    source=str(row.get("source") or "open_meteo"),
                    interval_seconds=interval_val,
                )
                updated_map[location_id] = rec

            if commit:
                self.weather_latest.update(updated_map)
                if batch_id is not None and (
                    self.last_weather_batch_id is None or batch_id > self.last_weather_batch_id
                ):
                    self.last_weather_batch_id = batch_id
                self._save_state_unlocked()
            elif batch_id is not None:
                self._pending_weather[batch_id] = dict(updated_map)
            return list(updated_map.values())

    def commit_weather_batch(self, batch_id: int) -> None:
        """Persist staged weather_latest updates after downstream sinks succeed."""
        with self._lock:
            staged = self._pending_weather.pop(batch_id, None)
            if staged is None:
                return
            self.weather_latest.update(staged)
            if self.last_weather_batch_id is None or batch_id > self.last_weather_batch_id:
                self.last_weather_batch_id = batch_id
            self._save_state_unlocked()

    def process_status_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
        commit: bool = True,
        now_utc: Optional[datetime] = None,
    ) -> StatusBatchResult:
        """Process one micro-batch of station_status rows (staging updates when commit=False)."""
        with self._lock:
            return self._process_status_batch_unlocked(
                rows,
                batch_id=batch_id,
                commit=commit,
                now_utc=now_utc,
            )

    def commit_status_batch(self, batch_id: int) -> None:
        """Apply staged status states, write alerts log, and persist checkpoint state."""
        with self._lock:
            staged = self._pending_status.pop(batch_id, None)
            if staged is None:
                return
            working_states, alerts = staged
            self.states.update(working_states)
            self._append_alerts_log(alerts)
            if self.last_batch_id is None or batch_id > self.last_batch_id:
                self.last_batch_id = batch_id
            self._save_state_unlocked()

    def process_batch(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
    ) -> tuple[list[DeltaRecord], list[AlertRecord]]:
        """Backward-compatible wrapper returning (deltas, alerts)."""
        res = self.process_status_batch(rows, batch_id=batch_id)
        return res.deltas, res.alerts

    def _normalize_status_rows(
        self,
        rows: list[dict[str, Any]],
    ) -> tuple[list[tuple[str, str, datetime, datetime, dict[str, Any]]], int]:
        """Validate status fields/timestamps and drop corrupt or missing records safely."""
        missing_data_dropped = 0
        normalized: list[tuple[str, str, datetime, datetime, dict[str, Any]]] = []
        for row in rows:
            system_id = str(row.get("system_id") or "")
            station_id = str(row.get("station_id") or "")
            snapshot_ts = _parse_dt(row.get("snapshot_ts"))
            last_reported = _parse_dt(row.get("last_reported"))
            event_ts = _parse_dt(row.get("event_ts")) or last_reported or snapshot_ts
            if not system_id or not station_id or event_ts is None:
                missing_data_dropped += 1
                continue

            is_virtual = bool(row.get("is_virtual", False)) or is_virtual_station_id(
                station_id, system_id
            )
            bikes = _safe_nonneg_int(row.get("num_bikes_available"))
            disabled, disabled_ok = _safe_opt_nonneg_int(row.get("num_bikes_disabled"), default=0)
            raw_docks = row.get("num_docks_available")
            if is_virtual and raw_docks is None:
                docks, docks_ok = None, True
            else:
                docks, docks_ok = _safe_opt_nonneg_int(raw_docks, default=0)
            docks_disabled, docks_dis_ok = _safe_opt_nonneg_int(row.get("num_docks_disabled"), default=0)
            raw_ebikes = row.get("num_ebikes_available")
            ebikes = None if raw_ebikes is None else _safe_nonneg_int(raw_ebikes)
            ebikes_ok = (raw_ebikes is None) or (ebikes is not None)
            if bikes is None or not disabled_ok or not docks_ok or not docks_dis_ok or not ebikes_ok:
                missing_data_dropped += 1
                continue

            raw_lbc = row.get("low_battery_count")
            low_battery_count = None if raw_lbc is None else _safe_nonneg_int(raw_lbc)
            low_battery_ratio = _safe_opt_float(row.get("low_battery_ratio"))

            snap_ts = snapshot_ts or event_ts
            normalized.append(
                (
                    system_id,
                    station_id,
                    event_ts,
                    snap_ts,
                    {
                        **row,
                        "_bikes": bikes,
                        "_disabled": disabled,
                        "_docks": docks,
                        "_docks_disabled": docks_disabled,
                        "_ebikes": ebikes,
                        "_is_virtual": is_virtual,
                        "_low_battery_count": low_battery_count,
                        "_low_battery_ratio": low_battery_ratio,
                    },
                )
            )
        normalized.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
        return normalized, missing_data_dropped

    def _is_station_alert_eligible(self, st: StationState) -> bool:
        """Skip DISCONNECTED alerts for low-volume virtual cells (< virtual_min_typical_bikes)."""
        if not st.is_virtual:
            return True
        if len(st.recent_bikes) < 3:
            return False
        return statistics.median(st.recent_bikes) >= self.config.alerts.virtual_min_typical_bikes

    def _scan_batch_silent_stations(
        self,
        all_states: dict[tuple[str, str], StationState],
        working_states: dict[tuple[str, str], StationState],
        reporting_keys: set[tuple[str, str]],
        system_max_event_ts: dict[str, datetime],
        system_max_ingest_ts: dict[str, datetime],
    ) -> tuple[set[tuple[str, str]], list[AlertRecord]]:
        """Detect per-system non-reporting stations (> disconnected_seconds) and stage alerts."""
        silent_keys: set[tuple[str, str]] = set()
        disconnect_alerts: list[AlertRecord] = []
        for key, st in all_states.items():
            if key in reporting_keys or not st.prev_is_installed:
                continue
            if not self._is_station_alert_eligible(st):
                continue
            if "DISCONNECTED" in st.active_alerts:
                silent_keys.add(key)
            if st.prev_event_ts is None:
                continue
            prev_dt = _parse_dt(st.prev_event_ts)
            ref_event_ts = system_max_event_ts.get(st.system_id)
            if prev_dt is None or ref_event_ts is None:
                continue
            gap_seconds = int((ref_event_ts - prev_dt).total_seconds())
            if gap_seconds <= self.config.alerts.disconnected_seconds:
                continue

            silent_keys.add(key)
            last_dt = _parse_dt(st.last_alert_ts)
            cooldown_elapsed = (
                last_dt is None
                or (ref_event_ts - last_dt).total_seconds() >= self.config.alerts.cooldown_seconds
            )
            if not cooldown_elapsed:
                continue

            mutated_st = working_states.get(key) or _clone_state(st)
            working_states[key] = mutated_st
            ref_iso = _format_iso(ref_event_ts)
            started_at = mutated_st.active_alerts.get("DISCONNECTED") or ref_iso
            mutated_st.active_alerts["DISCONNECTED"] = started_at
            mutated_st.last_alert_ts = ref_iso

            info = self.station_info.get(key)
            station_name = info.name if info is not None else None
            disconnect_alerts.append(
                _build_silent_disconnect_alert(
                    state=mutated_st,
                    started_at=started_at,
                    event_ts=ref_event_ts,
                    ingest_ts=system_max_ingest_ts.get(mutated_st.system_id) or ref_event_ts,
                    gap_seconds=gap_seconds,
                    alerts_cfg=self.config.alerts,
                    station_name=station_name,
                )
            )
        return silent_keys, disconnect_alerts

    def _build_cycle_metrics(
        self,
        batch_id: Optional[int],
        now_iso: str,
        input_rows: int,
        status_rt: list[StationStatusRtRecord],
        deltas: list[DeltaRecord],
        alerts: list[AlertRecord],
        all_states: dict[tuple[str, str], StationState],
        reporting_keys: set[tuple[str, str]],
        silent_keys: set[tuple[str, str]],
        missing_data_dropped: int,
        dup_or_stale_skipped: int,
    ) -> CycleMetricsRecord:
        """Assemble the 4-group per-cycle monitoring metrics record."""
        known_keys = set(all_states.keys()) | set(self.station_info.keys())
        known_by_sys: dict[str, int] = {}
        reporting_by_sys: dict[str, int] = {}
        for sys_id, _ in known_keys:
            known_by_sys[sys_id] = known_by_sys.get(sys_id, 0) + 1
        for sys_id, _ in reporting_keys:
            reporting_by_sys[sys_id] = reporting_by_sys.get(sys_id, 0) + 1
        systems_breakdown = {
            sys_id: {
                "reporting": reporting_by_sys.get(sys_id, 0),
                "known": known_by_sys[sys_id],
            }
            for sys_id in sorted(known_by_sys)
        }
        known_count = len(known_keys)
        reporting_count = len(reporting_keys)
        reporting_ratio = (reporting_count / known_count) if known_count > 0 else 0.0
        rebalance_filtered = sum(1 for d in deltas if d.is_rebalance == 1)

        return CycleMetricsRecord(
            batch_id=batch_id,
            emitted_at=now_iso,
            input_rows=input_rows,
            valid_rows=len(status_rt),
            reporting_stations=reporting_count,
            known_stations=known_count,
            reporting_ratio=reporting_ratio,
            silent_stations=len(silent_keys),
            missing_data_dropped=missing_data_dropped,
            dup_or_stale_skipped=dup_or_stale_skipped,
            deltas_emitted=len(deltas),
            rebalance_filtered=rebalance_filtered,
            alerts_emitted=len(alerts),
            systems=systems_breakdown,
        )

    def _process_status_batch_unlocked(
        self,
        rows: list[dict[str, Any]],
        batch_id: Optional[int] = None,
        commit: bool = True,
        now_utc: Optional[datetime] = None,
    ) -> StatusBatchResult:
        if (
            batch_id is not None
            and self.last_batch_id is not None
            and batch_id <= self.last_batch_id
        ):
            return StatusBatchResult([], [], [], metrics=None)

        now_dt = (
            now_utc.astimezone(timezone.utc)
            if now_utc is not None
            else datetime.now(timezone.utc)
        )
        now_iso = _format_iso(now_dt)

        normalized, missing_data_dropped = self._normalize_status_rows(rows)
        dup_or_stale_skipped = 0

        status_rt: list[StationStatusRtRecord] = []
        deltas: list[DeltaRecord] = []
        alerts: list[AlertRecord] = []
        working_states: dict[tuple[str, str], StationState] = {}
        reporting_keys: set[tuple[str, str]] = set()
        system_max_event_ts: dict[str, datetime] = {}
        system_max_ingest_ts: dict[str, datetime] = {}

        for system_id, station_id, event_ts, snapshot_ts, row in normalized:
            key = (system_id, station_id)
            state = working_states.get(key)
            if state is None:
                existing_state = self.states.get(key)
                state = (
                    _clone_state(existing_state)
                    if existing_state is not None
                    else StationState(system_id=system_id, station_id=station_id)
                )

            prev_dt = _parse_dt(state.prev_event_ts)
            prev_snap_dt = _parse_dt(state.prev_snapshot_ts)
            same_event_newer_snapshot = False
            if prev_dt is not None:
                if event_ts < prev_dt:
                    dup_or_stale_skipped += 1
                    continue
                if event_ts == prev_dt:
                    if prev_snap_dt is None or snapshot_ts <= prev_snap_dt:
                        dup_or_stale_skipped += 1
                        continue
                    same_event_newer_snapshot = True

            working_states[key] = state
            reporting_keys.add(key)

            prev_sys_max = system_max_event_ts.get(system_id)
            if prev_sys_max is None or event_ts > prev_sys_max:
                system_max_event_ts[system_id] = event_ts

            last_reported = _parse_dt(row.get("last_reported"))
            ingest_ts = (
                _parse_dt(row.get("ingest_ts"))
                or _parse_dt(row.get("fetched_at"))
                or snapshot_ts
            )
            prev_sys_ingest = system_max_ingest_ts.get(system_id)
            if prev_sys_ingest is None or ingest_ts > prev_sys_ingest:
                system_max_ingest_ts[system_id] = ingest_ts

            bikes = row["_bikes"]
            disabled = row["_disabled"]
            docks = row["_docks"]
            docks_disabled = row["_docks_disabled"]
            ebikes = row["_ebikes"]
            is_virtual = row["_is_virtual"]
            operator = str(row.get("operator") or get_operator(system_id))
            h3_cell = str(row["h3_cell"]) if row.get("h3_cell") is not None else None
            low_battery_count = row["_low_battery_count"]
            low_battery_ratio = row["_low_battery_ratio"]

            state.is_virtual = is_virtual
            state.operator = operator
            state.h3_cell = h3_cell
            if is_virtual:
                state.recent_bikes.append(bikes)
                if len(state.recent_bikes) > 60:
                    state.recent_bikes = state.recent_bikes[-60:]

            vt_raw = row.get("vehicle_types_available")
            cargo_bikes = _extract_cargo_bikes(vt_raw)
            vt_map = _extract_vehicle_types_map(vt_raw)
            is_installed = bool(row.get("is_installed", True))
            is_renting = bool(row.get("is_renting", True))
            is_returning = bool(row.get("is_returning", True))
            extra_raw = row.get("extra")
            extra = dict(extra_raw) if isinstance(extra_raw, dict) else {}
            info = self.station_info.get(key)
            station_name = info.name if info is not None else None
            if "is_charging" not in extra and info is not None:
                extra["is_charging"] = "true" if info.is_charging else "false"
            curr_cap = (
                (bikes + disabled)
                if is_virtual
                else (bikes + disabled + (docks or 0) + docks_disabled)
            )
            capacity = (
                None
                if is_virtual
                else (
                    info.capacity
                    if (info is not None and info.capacity is not None)
                    else (curr_cap if curr_cap > 0 else None)
                )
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
                    operator=operator,
                    h3_cell=h3_cell,
                    is_virtual=1 if is_virtual else 0,
                    low_battery_count=low_battery_count,
                    low_battery_ratio=low_battery_ratio,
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
                is_virtual=is_virtual,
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
            state.last_seen_utc = now_iso

        all_states = dict(self.states)
        all_states.update(working_states)
        silent_keys, disconnect_alerts = self._scan_batch_silent_stations(
            all_states=all_states,
            working_states=working_states,
            reporting_keys=reporting_keys,
            system_max_event_ts=system_max_event_ts,
            system_max_ingest_ts=system_max_ingest_ts,
        )
        alerts.extend(disconnect_alerts)
        all_states.update(working_states)

        metrics = self._build_cycle_metrics(
            batch_id=batch_id,
            now_iso=now_iso,
            input_rows=len(rows),
            status_rt=status_rt,
            deltas=deltas,
            alerts=alerts,
            all_states=all_states,
            reporting_keys=reporting_keys,
            silent_keys=silent_keys,
            missing_data_dropped=missing_data_dropped,
            dup_or_stale_skipped=dup_or_stale_skipped,
        )

        if commit:
            self.states.update(working_states)
            self._append_alerts_log(alerts)
            if batch_id is not None and (self.last_batch_id is None or batch_id > self.last_batch_id):
                self.last_batch_id = batch_id
            self._save_state_unlocked()
        elif batch_id is not None:
            self._pending_status[batch_id] = (working_states, list(alerts))

        return StatusBatchResult(
            status_rt=status_rt,
            deltas=deltas,
            alerts=alerts,
            metrics=metrics,
            missing_data_dropped=missing_data_dropped,
            dup_or_stale_skipped=dup_or_stale_skipped,
        )

    def scan_silent_stations(
        self,
        now_utc: Optional[datetime] = None,
        commit: bool = True,
    ) -> list[AlertRecord]:
        """Wall-clock watchdog scan detecting stations silent > disconnected_seconds even if all feeds stall."""
        with self._lock:
            now_dt = (
                now_utc.astimezone(timezone.utc)
                if now_utc is not None
                else datetime.now(timezone.utc)
            )
            now_iso = _format_iso(now_dt)
            alerts: list[AlertRecord] = []
            staged_states: dict[tuple[str, str], StationState] = {}

            for key, st in self.states.items():
                if not st.prev_is_installed:
                    continue
                if not self._is_station_alert_eligible(st):
                    continue
                ref_dt = _parse_dt(st.last_seen_utc) or _parse_dt(st.prev_event_ts)
                if ref_dt is None:
                    continue
                gap_seconds = int((now_dt - ref_dt).total_seconds())
                if gap_seconds <= self.config.alerts.disconnected_seconds:
                    continue

                last_dt = _parse_dt(st.last_alert_ts)
                cooldown_elapsed = (
                    last_dt is None
                    or (now_dt - last_dt).total_seconds() >= self.config.alerts.cooldown_seconds
                )
                if not cooldown_elapsed:
                    continue

                mutated = _clone_state(st)
                started_at = mutated.active_alerts.get("DISCONNECTED") or now_iso
                mutated.active_alerts["DISCONNECTED"] = started_at
                mutated.last_alert_ts = now_iso
                staged_states[key] = mutated

                info = self.station_info.get(key)
                station_name = info.name if info is not None else None
                alerts.append(
                    _build_silent_disconnect_alert(
                        state=mutated,
                        started_at=started_at,
                        event_ts=now_dt,
                        ingest_ts=now_dt,
                        gap_seconds=gap_seconds,
                        alerts_cfg=self.config.alerts,
                        station_name=station_name,
                    )
                )

            if not alerts:
                self._pending_watchdog = None
                return []

            if commit:
                self.states.update(staged_states)
                self._append_alerts_log(alerts)
                self._save_state_unlocked()
            else:
                self._pending_watchdog = (staged_states, list(alerts))
            return alerts

    def commit_silent_scan(self) -> None:
        """Persist staged watchdog DISCONNECTED alerts after downstream sinks succeed."""
        with self._lock:
            pending = self._pending_watchdog
            self._pending_watchdog = None
            if not pending:
                return
            staged_states, alerts = pending
            self.states.update(staged_states)
            self._append_alerts_log(alerts)
            self._save_state_unlocked()

    def record_metrics(
        self,
        metrics: Optional[CycleMetricsRecord],
        latency_stats: Any = None,
    ) -> Optional[CycleMetricsRecord]:
        """Attach batch end-to-end latency, log summary, and append structured JSONL metrics."""
        if metrics is None:
            return None
        if latency_stats is not None:
            metrics.e2e_latency_p50_ms = getattr(latency_stats, "p50_ms", None)
            metrics.e2e_latency_p95_ms = getattr(latency_stats, "p95_ms", None)
            metrics.e2e_latency_max_ms = getattr(latency_stats, "max_ms", None)

        log.info("%s", metrics.format_log())
        if self.metrics_log_path is not None:
            with self._lock:
                self.metrics_log_path.parent.mkdir(parents=True, exist_ok=True)
                with open(self.metrics_log_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(metrics.to_dict(), ensure_ascii=False) + "\n")
        return metrics
