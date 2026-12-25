"""H3 virtual station aggregation logic, anomaly guard, and atomic state."""
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import statistics
import time
from typing import Any, Callable, Optional

import h3

from common.envelope import StationInfoEnvelope, StationStatusEnvelope
from common.schemas.station_info import StationInfo
from common.schemas.station_status import StationStatus, VehicleCount, to_dt
from common.virtual_station import (
    H3_RESOLUTION,
    get_operator,
    is_in_depot,
    is_low_battery_range,
    is_vehicle_available,
    make_virtual_station_id,
    resolve_virtual_station_district,
)

log = logging.getLogger("speed.lib.virtual_station")

EBIKE_VEHICLE_TYPES = frozenset({"ebike", "electric_bike", "bicycle"})


@dataclass
class CellStats:
    """Aggregated counts for one H3 cell within a single snapshot."""

    available: int = 0
    disabled: int = 0
    ebikes: int = 0
    low_battery: int = 0
    vtypes: Counter = field(default_factory=Counter)


@dataclass
class SystemSnapshotBuffer:
    """In-flight vehicle buffer for a single (system_id, feed_ts) snapshot."""

    feed_ts: datetime
    first_received_mono: float
    last_received_mono: float
    source_version: str = "2.2"
    source_ttl: int = 60
    vehicles: dict[str, dict[str, Any]] = field(default_factory=dict)


class VirtualStationAggregator:
    """Aggregates dockless vehicle.status snapshots into H3 virtual stations."""

    def __init__(
        self,
        state_path: Optional[Path] = None,
        min_count_ratio: float = 0.5,
        history_size: int = 20,
        h3_fn: Optional[Callable[[float, float], str]] = None,
        center_fn: Optional[Callable[[str], tuple[float, float]]] = None,
    ) -> None:
        self.state_path = Path(state_path) if state_path is not None else None
        self.min_count_ratio = float(min_count_ratio)
        self.history_size = max(1, int(history_size))
        self.h3_fn = h3_fn or (lambda lat, lon: h3.latlng_to_cell(lat, lon, H3_RESOLUTION))
        self.center_fn = center_fn or h3.cell_to_latlng

        self.prev_active_cells: dict[str, set[str]] = {}
        self.emitted_info_cells: dict[str, set[str]] = {}
        self.recent_valid_counts: dict[str, list[int]] = {}
        self.last_processed_feed_ts: dict[str, str] = {}
        self.buffers: dict[str, dict[str, SystemSnapshotBuffer]] = {}

        if self.state_path is not None:
            self.load_state()

    @staticmethod
    def _backup_path(target: Path) -> Path:
        return target.with_name(target.name + ".bak")

    def _apply_loaded_payload(self, payload: dict[str, Any]) -> None:
        if not isinstance(payload, dict):
            raise ValueError("Virtual station state payload must be a JSON object")
        self.prev_active_cells = {
            str(k): set(str(c) for c in (v or []))
            for k, v in (payload.get("prev_active_cells") or {}).items()
        }
        self.emitted_info_cells = {
            str(k): set(str(c) for c in (v or []))
            for k, v in (payload.get("emitted_info_cells") or {}).items()
        }
        self.recent_valid_counts = {
            str(k): [int(x) for x in (v or [])][-self.history_size :]
            for k, v in (payload.get("recent_valid_counts") or {}).items()
        }
        self.last_processed_feed_ts = {
            str(k): str(v)
            for k, v in (payload.get("last_processed_feed_ts") or {}).items()
            if v
        }

    def load_state(self, path: Optional[Path] = None) -> None:
        """Restore persisted aggregator state with .bak fallback."""
        target = Path(path) if path is not None else self.state_path
        if target is None:
            return
        bak_path = self._backup_path(target)
        for candidate in (target, bak_path):
            if not candidate.exists():
                continue
            try:
                payload = json.loads(candidate.read_text(encoding="utf-8"))
                self._apply_loaded_payload(payload)
                if candidate == bak_path:
                    log.warning("Recovered virtual station state from backup: %s", bak_path)
                return
            except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                log.warning(
                    "Failed to load virtual station state from %s (%s); checking fallback",
                    candidate,
                    exc,
                )

        if target.exists() or bak_path.exists():
            log.warning(
                "Both %s and %s are unreadable/corrupt; starting with empty state",
                target,
                bak_path,
            )

    def save_state(self, path: Optional[Path] = None) -> None:
        """Persist aggregator state atomically via .tmp -> .bak -> os.replace."""
        target = Path(path) if path is not None else self.state_path
        if target is None:
            return
        target.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "prev_active_cells": {
                k: sorted(v) for k, v in sorted(self.prev_active_cells.items())
            },
            "emitted_info_cells": {
                k: sorted(v) for k, v in sorted(self.emitted_info_cells.items())
            },
            "recent_valid_counts": {
                k: list(v) for k, v in sorted(self.recent_valid_counts.items())
            },
            "last_processed_feed_ts": dict(sorted(self.last_processed_feed_ts.items())),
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

    def ingest_vehicle_envelope(
        self, env_dict: dict[str, Any], now_mono: Optional[float] = None
    ) -> bool:
        """Buffer one FreeBikeStatusEnvelope dict into its (system_id, feed_ts) snapshot."""
        if not isinstance(env_dict, dict) or env_dict.get("record_type") != "free_bike_status":
            return False
        p = env_dict.get("payload")
        if not isinstance(p, dict):
            return False

        lat = p.get("lat")
        lon = p.get("lon")
        if lat is None or lon is None:
            return False
        try:
            float(lat)
            float(lon)
        except (TypeError, ValueError):
            return False

        vid = str(p.get("vehicle_id") or p.get("bike_id") or "").strip()
        if not vid:
            return False

        system_id = str(p.get("system_id") or env_dict.get("system_id") or "").strip()
        if not system_id:
            return False

        try:
            feed_ts = to_dt(
                p.get("feed_last_updated")
                or p.get("snapshot_ts")
                or env_dict.get("source_last_updated")
            )
        except (TypeError, ValueError):
            return False
        if feed_ts is None:
            return False
        if feed_ts.tzinfo is None:
            feed_ts = feed_ts.replace(tzinfo=timezone.utc)

        last_ts_str = self.last_processed_feed_ts.get(system_id)
        if last_ts_str:
            last_ts = to_dt(last_ts_str)
            if last_ts is not None:
                if last_ts.tzinfo is None:
                    last_ts = last_ts.replace(tzinfo=timezone.utc)
                if feed_ts <= last_ts:
                    return False

        now_m = time.monotonic() if now_mono is None else float(now_mono)
        feed_ts_iso = feed_ts.isoformat()
        sys_buffers = self.buffers.setdefault(system_id, {})
        if feed_ts_iso not in sys_buffers:
            raw_ttl = env_dict.get("source_ttl")
            ttl = int(raw_ttl) if isinstance(raw_ttl, (int, float)) else 60
            ver = str(env_dict.get("source_version") or p.get("source_version") or "2.2")
            sys_buffers[feed_ts_iso] = SystemSnapshotBuffer(
                feed_ts=feed_ts,
                first_received_mono=now_m,
                last_received_mono=now_m,
                source_version=ver,
                source_ttl=ttl,
            )
        buf = sys_buffers[feed_ts_iso]
        buf.last_received_mono = now_m
        buf.vehicles[vid] = p
        return True

    def process_snapshot(
        self,
        system_id: str,
        feed_ts: datetime,
        vehicles: list[dict[str, Any]],
        source_version: str = "2.2",
        source_ttl: int = 60,
        ingest_ts: Optional[datetime] = None,
    ) -> tuple[list[StationStatusEnvelope], list[StationInfoEnvelope], dict[str, Any]]:
        """Aggregate one complete system snapshot into virtual station status and info envelopes."""
        if feed_ts.tzinfo is None:
            feed_ts = feed_ts.replace(tzinfo=timezone.utc)

        kept: list[tuple[dict[str, Any], float, float]] = []
        depot_excluded = 0
        for v in vehicles:
            lat = v.get("lat")
            lon = v.get("lon")
            if lat is None or lon is None:
                continue
            try:
                lat_f = float(lat)
                lon_f = float(lon)
            except (TypeError, ValueError):
                continue
            if is_in_depot(lat_f, lon_f):
                depot_excluded += 1
                continue
            kept.append((v, lat_f, lon_f))

        total_raw = len(kept)
        history = self.recent_valid_counts.get(system_id, [])

        if total_raw == 0:
            log.warning(
                "[%s] Anomaly guard aborted snapshot %s: 0 non-depot vehicles (depot_excluded=%d)",
                system_id,
                feed_ts.isoformat(),
                depot_excluded,
            )
            return (
                [],
                [],
                {
                    "status": "aborted_anomaly",
                    "reason": "empty_after_depot_filter",
                    "system_id": system_id,
                    "total_raw": 0,
                    "depot_excluded": depot_excluded,
                },
            )

        if len(history) >= 3:
            med = statistics.median(history)
            if med > 0 and total_raw < self.min_count_ratio * med:
                log.warning(
                    "[%s] Anomaly guard aborted snapshot %s: total_raw=%d < %.2f * median(%.1f)",
                    system_id,
                    feed_ts.isoformat(),
                    total_raw,
                    self.min_count_ratio,
                    med,
                )
                return (
                    [],
                    [],
                    {
                        "status": "aborted_anomaly",
                        "reason": "sudden_drop",
                        "system_id": system_id,
                        "total_raw": total_raw,
                        "median": med,
                        "depot_excluded": depot_excluded,
                    },
                )

        buckets: dict[str, CellStats] = defaultdict(CellStats)
        for v, lat_f, lon_f in kept:
            cell = self.h3_fn(lat_f, lon_f)
            is_disabled = bool(v.get("is_disabled", False))
            is_reserved = bool(v.get("is_reserved", False))
            range_m = v.get("current_range_meters")
            if is_disabled:
                buckets[cell].disabled += 1
                continue
            if not is_vehicle_available(is_disabled, is_reserved, range_m):
                continue
            b = buckets[cell]
            b.available += 1
            vtype = str(v.get("vehicle_type") or "unknown")
            b.vtypes[vtype] += 1
            if vtype in EBIKE_VEHICLE_TYPES:
                b.ebikes += 1
            if is_low_battery_range(range_m):
                b.low_battery += 1

        now_ts = ingest_ts or datetime.now(timezone.utc)
        op = get_operator(system_id)
        prev_cells = self.prev_active_cells.get(system_id, set())
        emitted_info = self.emitted_info_cells.get(system_id, set())

        active_cells = {c for c, b in buckets.items() if b.available > 0}
        vanished_cells = prev_cells - active_cells
        target_cells = sorted(active_cells | vanished_cells)

        status_envelopes: list[StationStatusEnvelope] = []
        info_envelopes: list[StationInfoEnvelope] = []
        new_info_cells: set[str] = set()

        for cell in target_cells:
            lat_c, lon_c = self.center_fn(cell)
            district = resolve_virtual_station_district(system_id, lat_c)
            station_id = make_virtual_station_id(system_id, cell)
            extra_meta = {"district": district, "h3_resolution": H3_RESOLUTION}

            if cell not in emitted_info:
                info_payload = StationInfo(
                    system_id=system_id,
                    operator=op,
                    station_id=station_id,
                    h3_cell=cell,
                    is_virtual=True,
                    name=f"[{district}] {op.title()} {cell}",
                    lat=lat_c,
                    lon=lon_c,
                    capacity=None,
                    is_charging=False,
                    extra=extra_meta,
                    source_version=source_version,
                    updated_at=now_ts,
                )
                info_envelopes.append(
                    StationInfoEnvelope(
                        system_id=system_id,
                        source_version=source_version,
                        source_last_updated=feed_ts,
                        source_ttl=source_ttl,
                        fetched_at=now_ts,
                        payload=info_payload,
                    )
                )
                new_info_cells.add(cell)

            if cell in active_cells:
                b = buckets[cell]
                num_bikes = b.available
                num_disabled = b.disabled
                num_ebikes = b.ebikes
                low_bat_count = b.low_battery
                low_bat_ratio = round(b.low_battery / b.available, 4)
                vtypes_list = [
                    VehicleCount(vehicle_type_id=k, count=cnt)
                    for k, cnt in sorted(b.vtypes.items())
                ]
            else:
                b = buckets.get(cell)
                num_bikes = 0
                num_disabled = b.disabled if b is not None else 0
                num_ebikes = 0
                low_bat_count = 0
                low_bat_ratio = 0.0
                vtypes_list = []

            status_payload = StationStatus(
                system_id=system_id,
                operator=op,
                station_id=station_id,
                h3_cell=cell,
                is_virtual=True,
                snapshot_ts=feed_ts,
                last_reported=feed_ts,
                num_bikes_available=num_bikes,
                num_bikes_disabled=num_disabled,
                num_docks_available=None,
                num_docks_disabled=0,
                num_ebikes_available=num_ebikes,
                low_battery_count=low_bat_count,
                low_battery_ratio=low_bat_ratio,
                is_installed=True,
                is_renting=True,
                is_returning=False,
                vehicle_types_available=vtypes_list,
                extra=extra_meta,
                source_version=source_version,
                ingest_ts=now_ts,
            )
            status_envelopes.append(
                StationStatusEnvelope(
                    system_id=system_id,
                    source_version=source_version,
                    source_last_updated=feed_ts,
                    source_ttl=source_ttl,
                    fetched_at=now_ts,
                    payload=status_payload,
                )
            )

        self.prev_active_cells[system_id] = active_cells
        self.emitted_info_cells[system_id] = emitted_info | new_info_cells
        new_hist = list(history) + [total_raw]
        self.recent_valid_counts[system_id] = new_hist[-self.history_size :]
        self.last_processed_feed_ts[system_id] = feed_ts.isoformat()

        return (
            status_envelopes,
            info_envelopes,
            {
                "status": "ok",
                "system_id": system_id,
                "total_raw": total_raw,
                "depot_excluded": depot_excluded,
                "active_cells": len(active_cells),
                "vanished_cells": len(vanished_cells),
                "new_info_cells": len(new_info_cells),
            },
        )

    def flush_ready(
        self,
        now_mono: Optional[float] = None,
        quiet_s: float = 5.0,
        max_wait_s: float = 20.0,
        force: bool = False,
    ) -> tuple[list[StationStatusEnvelope], list[StationInfoEnvelope]]:
        """Flush buffered snapshots that reached quiet_s, max_wait_s, or force=True."""
        now_m = time.monotonic() if now_mono is None else float(now_mono)
        all_statuses: list[StationStatusEnvelope] = []
        all_infos: list[StationInfoEnvelope] = []

        for system_id in list(self.buffers.keys()):
            sys_buffers = self.buffers[system_id]
            ready_items = sorted(sys_buffers.items(), key=lambda kv: kv[1].feed_ts)
            for feed_ts_iso, buf in ready_items:
                is_quiet = (now_m - buf.last_received_mono) >= quiet_s
                is_expired = (now_m - buf.first_received_mono) >= max_wait_s
                if force or is_quiet or is_expired:
                    del sys_buffers[feed_ts_iso]
                    statuses, infos, _ = self.process_snapshot(
                        system_id=system_id,
                        feed_ts=buf.feed_ts,
                        vehicles=list(buf.vehicles.values()),
                        source_version=buf.source_version,
                        source_ttl=buf.source_ttl,
                    )
                    all_statuses.extend(statuses)
                    all_infos.extend(infos)
            if not sys_buffers:
                del self.buffers[system_id]

        return all_statuses, all_infos
