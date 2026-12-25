"""Unit and offline integration tests for VirtualStationAggregator (EXT-06)."""
from datetime import datetime, timezone
import json
from pathlib import Path

import h3

from common.envelope import parse_envelope
from common.schemas.free_bike_status import normalize_free_bike
from common.virtual_station import DEPOT_LAT, DEPOT_LON, H3_RESOLUTION, is_in_depot
from speed.jobs.virtual_station_aggregator import _emit_and_commit, main as cli_main
from speed.lib.virtual_station import VirtualStationAggregator


def _make_vehicle_envelope(
    vid: str,
    lat: float,
    lon: float,
    feed_ts: str = "2026-12-22T13:00:00Z",
    system_id: str = "veo-nyc",
    is_disabled: bool = False,
    is_reserved: bool = False,
    current_range_meters: float | None = 15000.0,
    vehicle_type: str = "scooter",
) -> dict:
    return {
        "schema_version": "1.0",
        "record_type": "free_bike_status",
        "system_id": system_id,
        "source_version": "2.2",
        "source_last_updated": feed_ts,
        "source_ttl": 60,
        "fetched_at": feed_ts,
        "payload": {
            "system_id": system_id,
            "operator": "veo" if system_id.startswith("veo") else "lime",
            "bike_id": vid,
            "vehicle_id": vid,
            "vehicle_type": vehicle_type,
            "snapshot_ts": feed_ts,
            "feed_last_updated": feed_ts,
            "last_reported": feed_ts,
            "lat": lat,
            "lon": lon,
            "is_reserved": is_reserved,
            "is_disabled": is_disabled,
            "current_range_meters": current_range_meters,
            "source_version": "2.2",
            "ingest_ts": feed_ts,
        },
    }


def test_snapshot_aggregation_depot_filter_and_low_battery(tmp_path):
    agg = VirtualStationAggregator(state_path=tmp_path / "vsa_state.json")

    # Cell A: Bronx (40.850, -73.860)
    # Cell B: Bronx (40.870, -73.880)
    cell_a = h3.latlng_to_cell(40.850, -73.860, H3_RESOLUTION)
    cell_b = h3.latlng_to_cell(40.870, -73.880, H3_RESOLUTION)
    assert cell_a != cell_b

    envelopes = [
        # Depot vehicle -> must be excluded
        _make_vehicle_envelope("v-depot", DEPOT_LAT, DEPOT_LON),
        # Cell A: 2 available (1 low battery scooter, 1 normal ebike), 1 disabled, 1 reserved, 1 range=0
        _make_vehicle_envelope("v1", 40.850, -73.860, current_range_meters=3200.0, vehicle_type="scooter"),
        _make_vehicle_envelope("v2", 40.8501, -73.8601, current_range_meters=None, vehicle_type="ebike"),
        _make_vehicle_envelope("v3", 40.8502, -73.8602, is_disabled=True, current_range_meters=10000.0),
        _make_vehicle_envelope("v4", 40.8503, -73.8603, is_reserved=True, current_range_meters=10000.0),
        _make_vehicle_envelope("v5", 40.8504, -73.8604, current_range_meters=0.0),
        # Cell B: 1 available scooter
        _make_vehicle_envelope("v6", 40.870, -73.880, current_range_meters=12000.0, vehicle_type="scooter"),
    ]
    for env in envelopes:
        assert agg.ingest_vehicle_envelope(env, now_mono=10.0)

    statuses, infos = agg.flush_ready(now_mono=16.0, quiet_s=5.0, max_wait_s=20.0)
    assert len(statuses) == 2
    assert len(infos) == 2

    by_id = {s.payload.station_id: s for s in statuses}
    st_a = by_id[f"veo-nyc:{cell_a}"]
    assert st_a.payload.station_id == f"veo-nyc:{cell_a}"
    assert st_a.payload.is_virtual is True
    assert st_a.payload.operator == "veo"
    assert st_a.payload.h3_cell == cell_a
    assert st_a.payload.num_docks_available is None
    assert st_a.payload.num_bikes_available == 2
    assert st_a.payload.num_bikes_disabled == 1
    assert st_a.payload.num_ebikes_available == 1
    assert st_a.payload.low_battery_count == 1
    assert st_a.payload.low_battery_ratio == 0.5
    assert st_a.payload.last_reported == datetime(2026, 12, 22, 13, 0, 0, tzinfo=timezone.utc)
    assert st_a.payload.extra["district"] == "Bronx"

    # Parse back through common.envelope.parse_envelope to verify contract
    parsed = parse_envelope(st_a.model_dump_json())
    assert parsed.payload.num_docks_available is None

    info_by_id = {i.payload.station_id: i for i in infos}
    info_a = info_by_id[f"veo-nyc:{cell_a}"]
    assert info_a.payload.capacity is None
    assert info_a.payload.is_virtual is True
    assert info_a.payload.name == f"[Bronx] Veo {cell_a}"


def test_zero_vehicle_emission_without_spam_and_state_restart(tmp_path):
    state_file = tmp_path / "vsa_state.json"
    agg = VirtualStationAggregator(state_path=state_file)
    cell_a = h3.latlng_to_cell(40.850, -73.860, H3_RESOLUTION)
    cell_b = h3.latlng_to_cell(40.870, -73.880, H3_RESOLUTION)

    # Snapshot 1: A=1, B=1
    agg.ingest_vehicle_envelope(_make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T13:00:00Z"), now_mono=0.0)
    agg.ingest_vehicle_envelope(_make_vehicle_envelope("v2", 40.870, -73.880, "2026-12-22T13:00:00Z"), now_mono=0.0)
    statuses1, infos1 = agg.flush_ready(force=True)
    assert len(statuses1) == 2
    assert len(infos1) == 2
    agg.save_state()

    # Restart aggregator from state file
    agg2 = VirtualStationAggregator(state_path=state_file)
    assert agg2.prev_active_cells["veo-nyc"] == {cell_a, cell_b}
    assert agg2.emitted_info_cells["veo-nyc"] == {cell_a, cell_b}

    # Stale snapshot must be ignored
    assert not agg2.ingest_vehicle_envelope(
        _make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T13:00:00Z"), now_mono=1.0
    )

    # Snapshot 2: only A=1 (B vanished) -> B emitted once with 0 bikes; no new station.info
    agg2.ingest_vehicle_envelope(_make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T13:01:00Z"), now_mono=2.0)
    statuses2, infos2 = agg2.flush_ready(force=True)
    assert len(infos2) == 0
    by_id2 = {s.payload.station_id: s.payload for s in statuses2}
    assert by_id2[f"veo-nyc:{cell_a}"].num_bikes_available == 1
    assert by_id2[f"veo-nyc:{cell_b}"].num_bikes_available == 0
    assert by_id2[f"veo-nyc:{cell_b}"].low_battery_count == 0
    assert by_id2[f"veo-nyc:{cell_b}"].low_battery_ratio == 0.0
    assert by_id2[f"veo-nyc:{cell_b}"].num_docks_available is None

    # Snapshot 3: only A=1 -> B must NOT be emitted again
    agg2.ingest_vehicle_envelope(_make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T13:02:00Z"), now_mono=3.0)
    statuses3, infos3 = agg2.flush_ready(force=True)
    assert [s.payload.station_id for s in statuses3] == [f"veo-nyc:{cell_a}"]
    assert infos3 == []


def test_anomaly_guard_aborts_sudden_drop_and_empty(tmp_path):
    agg = VirtualStationAggregator(state_path=tmp_path / "vsa.json", min_count_ratio=0.5)
    cell_a = h3.latlng_to_cell(40.850, -73.860, H3_RESOLUTION)

    # 3 healthy snapshots with 10 vehicles each
    for idx in range(3):
        ts = f"2026-12-22T13:0{idx}:00Z"
        vehicles = [
            _make_vehicle_envelope(f"v{i}", 40.850, -73.860, ts)["payload"]
            for i in range(10)
        ]
        statuses, _, meta = agg.process_snapshot(
            "veo-nyc", datetime(2026, 12, 22, 13, idx, 0, tzinfo=timezone.utc), vehicles
        )
        assert meta["status"] == "ok"
        assert len(statuses) == 1

    # Snapshot 4 drops to 3 vehicles (< 0.5 * 10) -> must abort and preserve state
    drop_vehicles = [
        _make_vehicle_envelope(f"v{i}", 40.850, -73.860, "2026-12-22T13:03:00Z")["payload"]
        for i in range(3)
    ]
    statuses_drop, infos_drop, meta_drop = agg.process_snapshot(
        "veo-nyc", datetime(2026, 12, 22, 13, 3, 0, tzinfo=timezone.utc), drop_vehicles
    )
    assert statuses_drop == []
    assert infos_drop == []
    assert meta_drop["status"] == "aborted_anomaly"
    assert meta_drop["reason"] == "sudden_drop"
    assert agg.prev_active_cells["veo-nyc"] == {cell_a}
    assert agg.last_processed_feed_ts["veo-nyc"] == "2026-12-22T13:02:00+00:00"

    # Empty non-depot snapshot -> must also abort
    depot_only = [_make_vehicle_envelope("vd", DEPOT_LAT, DEPOT_LON)["payload"]]
    statuses_empty, _, meta_empty = agg.process_snapshot(
        "veo-nyc", datetime(2026, 12, 22, 13, 4, 0, tzinfo=timezone.utc), depot_only
    )
    assert statuses_empty == []
    assert meta_empty["status"] == "aborted_anomaly"


def test_backup_state_recovery_and_cli_jsonl_mode(tmp_path):
    state_path = tmp_path / "vsa_state.json"
    agg = VirtualStationAggregator(state_path=state_path)
    agg.ingest_vehicle_envelope(_make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T13:00:00Z"), now_mono=0.0)
    agg.flush_ready(force=True)
    agg.save_state()

    # Second save creates .bak, then corrupt primary file
    agg.ingest_vehicle_envelope(_make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T13:01:00Z"), now_mono=1.0)
    agg.flush_ready(force=True)
    agg.save_state()
    state_path.write_text("{corrupt json", encoding="utf-8")

    recovered = VirtualStationAggregator(state_path=state_path)
    assert recovered.last_processed_feed_ts["veo-nyc"] == "2026-12-22T13:00:00+00:00"

    # Test CLI --jsonl-in mode
    jsonl_in = tmp_path / "in.jsonl"
    out_dir = tmp_path / "out"
    cli_state = tmp_path / "cli_state.json"
    rows = [
        _make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T14:00:00Z"),
        _make_vehicle_envelope("v2", DEPOT_LAT, DEPOT_LON, "2026-12-22T14:00:00Z"),
    ]
    jsonl_in.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    rc = cli_main(
        [
            "--jsonl-in",
            str(jsonl_in),
            "--jsonl-out-dir",
            str(out_dir),
            "--state",
            str(cli_state),
        ]
    )
    assert rc == 0
    assert (out_dir / "station.status.veo-nyc.jsonl").exists()
    assert (out_dir / "station.info.veo-nyc.jsonl").exists()
    assert cli_state.exists()


def test_offline_real_veo_raw_snapshot_if_present(tmp_path):
    raw_file = Path("out/raw.http_response.veo-nyc.jsonl")
    if not raw_file.exists():
        raw_file = Path("data/raw/raw.http_response.veo-nyc.jsonl")
    if not raw_file.exists():
        return

    first_line = raw_file.read_text(encoding="utf-8").splitlines()[0]
    raw_env = json.loads(first_line)
    feed = raw_env["payload"]
    vehicles = normalize_free_bike(feed, "veo-nyc")
    depot_count = sum(1 for v in vehicles if v.lat is not None and v.lon is not None and is_in_depot(v.lat, v.lon))

    agg = VirtualStationAggregator(state_path=tmp_path / "real_vsa.json")
    statuses, infos, meta = agg.process_snapshot(
        system_id="veo-nyc",
        feed_ts=vehicles[0].snapshot_ts,
        vehicles=[v.model_dump() for v in vehicles],
    )
    assert meta["status"] == "ok"
    assert meta["depot_excluded"] == depot_count
    assert len(statuses) > 0
    assert len(infos) == len(statuses)
    assert all(s.payload.num_docks_available is None for s in statuses)
    assert all(s.payload.is_virtual is True for s in statuses)
    assert all(s.payload.station_id.startswith("veo-nyc:") for s in statuses)


def test_emit_and_commit_orders_info_before_status_and_uses_station_id_key(tmp_path):
    class FakeProducer:
        def __init__(self):
            self.produced = []
            self.flushed = False

        def produce(self, topic, key, value):
            self.produced.append((topic, key.decode("utf-8"), json.loads(value.decode("utf-8"))))

        def poll(self, _timeout):
            return 0

        def flush(self, _timeout):
            self.flushed = True
            return 0

    class FakeConsumer:
        def __init__(self):
            self.committed = False

        def commit(self, asynchronous=False):
            assert asynchronous is False
            self.committed = True

    state_path = tmp_path / "kafka_state.json"
    agg = VirtualStationAggregator(state_path=state_path)
    agg.ingest_vehicle_envelope(_make_vehicle_envelope("v1", 40.850, -73.860, "2026-12-22T15:00:00Z"), now_mono=0.0)
    statuses, infos = agg.flush_ready(force=True)

    producer = FakeProducer()
    consumer = FakeConsumer()
    _emit_and_commit(producer, consumer, agg, statuses, infos, "station.status", "station.info")

    assert producer.flushed is True
    assert consumer.committed is True
    assert state_path.exists()
    assert len(producer.produced) == 2
    assert producer.produced[0][0] == "station.info"
    assert producer.produced[1][0] == "station.status"
    expected_cell = h3.latlng_to_cell(40.850, -73.860, H3_RESOLUTION)
    assert producer.produced[0][1] == f"veo-nyc:{expected_cell}"
    assert producer.produced[1][1] == f"veo-nyc:{expected_cell}"

