"""Unit tests for Job A (Speed Layer) virtual station support (EXT-07)."""
from datetime import datetime, timedelta, timezone

from speed.lib.clickhouse_sink import (
    ClickHouseSink,
    DIM_STATION_COLUMNS,
    STATION_STATUS_COLUMNS,
)
from speed.lib.config import load_config
from speed.lib.models import StationInfoRecord, StationState
from speed.lib.processor import StatefulStationProcessor


def _ts(offset_s: int) -> str:
    base = datetime(2026, 12, 22, 13, 0, 0, tzinfo=timezone.utc)
    return (base + timedelta(seconds=offset_s)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _virtual_status_row(
    offset_s: int,
    bikes: int,
    system_id: str = "veo-nyc",
    h3_cell: str = "882a100d63fffff",
    low_battery_count: int = 0,
    low_battery_ratio: float = 0.0,
    ebikes: int = 0,
) -> dict:
    ts = _ts(offset_s)
    return {
        "system_id": system_id,
        "station_id": f"{system_id}:{h3_cell}",
        "operator": "veo",
        "h3_cell": h3_cell,
        "is_virtual": True,
        "snapshot_ts": ts,
        "last_reported": ts,
        "ingest_ts": ts,
        "num_bikes_available": bikes,
        "num_bikes_disabled": 0,
        "num_docks_available": None,
        "num_docks_disabled": 0,
        "num_ebikes_available": ebikes,
        "low_battery_count": low_battery_count,
        "low_battery_ratio": low_battery_ratio,
        "is_installed": True,
        "is_renting": True,
        "is_returning": True,
        "vehicle_types_available": [{"vehicle_type_id": "scooter", "count": bikes}],
        "source_version": "2.2",
    }


def _real_status_row(
    offset_s: int,
    bikes: int,
    docks: int,
    ebikes: int = 2,
    station_id: str = "66db237e-0aca-11e7-82f6-3863bb44ef7c",
) -> dict:
    ts = _ts(offset_s)
    return {
        "system_id": "lyft_nyc",
        "station_id": station_id,
        "snapshot_ts": ts,
        "last_reported": ts,
        "ingest_ts": ts,
        "num_bikes_available": bikes,
        "num_bikes_disabled": 0,
        "num_docks_available": docks,
        "num_docks_disabled": 0,
        "num_ebikes_available": ebikes,
        "is_installed": True,
        "is_renting": True,
        "is_returning": True,
        "vehicle_types_available": [],
        "source_version": "1.1",
    }


def test_config_loads_virtual_station_defaults():
    cfg = load_config()
    assert cfg.alerts.virtual_min_typical_bikes == 10
    assert cfg.alerts.low_battery_range_meters == 5000.0


def test_virtual_station_preserves_none_docks_and_battery_metrics_to_clickhouse():
    proc = StatefulStationProcessor(alerts_log_path=None)
    row = _virtual_status_row(0, bikes=8, low_battery_count=3, low_battery_ratio=0.25)

    res = proc.process_status_batch([row], batch_id=1)
    assert len(res.status_rt) == 1
    rec = res.status_rt[0]

    assert rec.num_docks_available is None
    assert rec.capacity is None
    assert rec.operator == "veo"
    assert rec.h3_cell == "882a100d63fffff"
    assert rec.is_virtual == 1
    assert rec.low_battery_count == 3
    assert rec.low_battery_ratio == 0.25

    sink = ClickHouseSink(auto_init=False, client=object())
    ch_rows = sink._status_rows(res.status_rt)
    assert len(ch_rows) == 1
    mapped = dict(zip(STATION_STATUS_COLUMNS, ch_rows[0]))
    assert mapped["num_docks_available"] is None
    assert mapped["operator"] == "veo"
    assert mapped["h3_cell"] == "882a100d63fffff"
    assert mapped["is_virtual"] == 1
    assert mapped["low_battery_count"] == 3
    assert mapped["low_battery_ratio"] == 0.25


def test_virtual_station_never_emits_full_or_low_battery_alert():
    proc = StatefulStationProcessor(alerts_log_path=None)
    # 5 cycles with high bike count (>10), ebikes dropping from 4 to 0, and docks=None
    all_alerts = []
    for i, eb in enumerate([4, 2, 0, 0, 0]):
        res = proc.process_status_batch(
            [_virtual_status_row(i * 60, bikes=15, low_battery_count=5, low_battery_ratio=0.33, ebikes=eb)],
            batch_id=i + 1,
        )
        all_alerts.extend(res.alerts)

    assert [a for a in all_alerts if a.alert_type == "FULL"] == []
    assert [a for a in all_alerts if a.alert_type == "LOW_BATTERY"] == []


def test_virtual_station_low_baseline_suppresses_empty_and_disconnect_alerts():
    proc = StatefulStationProcessor(alerts_log_path=None)
    # Baseline median = 5 (< 10), then drops to 0 for 3 consecutive cycles
    bikes_seq = [5, 5, 5, 0, 0, 0]
    all_alerts = []
    for idx, bikes in enumerate(bikes_seq):
        res = proc.process_status_batch(
            [_virtual_status_row(idx * 60, bikes=bikes)],
            batch_id=idx + 1,
        )
        all_alerts.extend(res.alerts)

    assert all_alerts == []

    # Watchdog scan far in the future also suppresses DISCONNECTED for low-baseline cells
    silent_alerts = proc.scan_silent_stations(
        now_utc=datetime(2026, 12, 22, 14, 0, 0, tzinfo=timezone.utc)
    )
    assert silent_alerts == []


def test_virtual_station_high_baseline_emits_empty_alert_and_delta_works():
    proc = StatefulStationProcessor(alerts_log_path=None)
    # Baseline median = 12 (>= 10), then drops to 0 for 3 consecutive cycles
    bikes_seq = [12, 12, 12, 12, 0, 0, 0]
    all_alerts = []
    all_deltas = []
    for idx, bikes in enumerate(bikes_seq):
        batch_now = datetime(2026, 12, 22, 13, 0, 0, tzinfo=timezone.utc) + timedelta(
            seconds=idx * 60
        )
        res = proc.process_status_batch(
            [_virtual_status_row(idx * 60, bikes=bikes)],
            batch_id=idx + 1,
            now_utc=batch_now,
        )
        all_alerts.extend(res.alerts)
        all_deltas.extend(res.deltas)

    empty_alerts = [a for a in all_alerts if a.alert_type == "EMPTY" and a.is_active == 1]
    assert len(empty_alerts) == 1
    assert empty_alerts[0].system_id == "veo-nyc"
    assert len(all_deltas) >= 1  # No TypeError on prev_docks=None

    # Watchdog scan triggers DISCONNECTED for high-baseline virtual cell after cooldown + disconnect timeout
    silent_alerts = proc.scan_silent_stations(
        now_utc=datetime(2026, 12, 22, 14, 0, 0, tzinfo=timezone.utc)
    )
    assert len(silent_alerts) == 1
    assert silent_alerts[0].alert_type == "DISCONNECTED"


def test_real_station_preserves_full_and_low_battery_behavior():
    proc = StatefulStationProcessor(alerts_log_path=None)
    all_alerts = []
    # Station A: docks=0 for 3 cycles -> FULL
    for idx in range(3):
        res = proc.process_status_batch(
            [_real_status_row(idx * 60, bikes=20, docks=0, ebikes=2, station_id="real-full")],
            batch_id=idx + 1,
        )
        all_alerts.extend(res.alerts)
        assert res.status_rt[0].num_docks_available == 0
        assert res.status_rt[0].is_virtual == 0
        assert res.status_rt[0].operator == "citibike"

    # Station B: ebikes 2 -> 0 -> LOW_BATTERY
    for idx, eb in enumerate([2, 0]):
        res = proc.process_status_batch(
            [_real_status_row((idx + 3) * 60, bikes=10, docks=10, ebikes=eb, station_id="real-bat")],
            batch_id=idx + 4,
        )
        all_alerts.extend(res.alerts)

    alert_types = {a.alert_type for a in all_alerts if a.is_active == 1}
    assert "FULL" in alert_types
    assert "LOW_BATTERY" in alert_types


def test_station_info_and_state_persistence_two_phase_commit(tmp_path):
    state_file = tmp_path / "state.json"
    proc = StatefulStationProcessor(state_path=state_file, alerts_log_path=None)

    info_recs = proc.process_station_info_batch(
        [
            {
                "system_id": "veo-nyq",
                "station_id": "veo-nyq:882a100d63fffff",
                "name": "[Queens] Veo 882a100d63fffff",
                "lat": 40.75,
                "lon": -73.85,
                "capacity": None,
                "operator": "veo",
                "h3_cell": "882a100d63fffff",
                "is_virtual": True,
                "updated_at": _ts(0),
            }
        ],
        batch_id=1,
    )
    assert len(info_recs) == 1
    sink = ClickHouseSink(auto_init=False, client=object())
    dim_mapped = dict(zip(DIM_STATION_COLUMNS, sink._station_info_rows(info_recs)[0]))
    assert dim_mapped["operator"] == "veo"
    assert dim_mapped["h3_cell"] == "882a100d63fffff"
    assert dim_mapped["is_virtual"] == 1
    assert dim_mapped["capacity"] is None

    # 2-phase commit: staged batch does not mutate committed state until commit_status_batch
    proc.process_status_batch(
        [_virtual_status_row(60, bikes=11, system_id="veo-nyq")],
        batch_id=2,
        commit=False,
    )
    assert ("veo-nyq", "veo-nyq:882a100d63fffff") not in proc.states
    proc.commit_status_batch(2)
    assert ("veo-nyq", "veo-nyq:882a100d63fffff") in proc.states

    # Reload from disk and verify prev_docks stays None and recent_bikes is preserved
    reloaded = StatefulStationProcessor(state_path=state_file, alerts_log_path=None)
    st = reloaded.states[("veo-nyq", "veo-nyq:882a100d63fffff")]
    assert st.prev_docks is None
    assert st.is_virtual is True
    assert st.operator == "veo"
    assert st.h3_cell == "882a100d63fffff"
    assert st.recent_bikes == [11]
    assert isinstance(StationState.from_dict(st.to_dict()), StationState)
    assert isinstance(StationInfoRecord.from_dict(info_recs[0].to_dict()), StationInfoRecord)
