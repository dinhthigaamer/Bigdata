import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from common.envelope import FreeBikeStatusEnvelope, parse_envelope
from common.schemas.free_bike_status import FreeBikeStatus, normalize_free_bike
from common.schemas.station_info import normalize_information
from common.schemas.station_status import StationStatus, normalize_status
from common.virtual_station import (
    DEPOT_LAT,
    DEPOT_LON,
    H3_RESOLUTION,
    LOW_BATTERY_RANGE_M,
    get_operator,
    haversine_m,
    is_in_depot,
    is_low_battery_range,
    is_vehicle_available,
    is_virtual_station_id,
    make_virtual_station_id,
    resolve_virtual_station_district,
)


def test_virtual_station_helpers():
    assert H3_RESOLUTION == 8
    assert LOW_BATTERY_RANGE_M == 5000.0
    assert get_operator("lyft_nyc") == "citibike"
    assert get_operator("veo-nyc") == "veo"
    assert get_operator("veo-nyq") == "veo"
    assert get_operator("lime_new_york") == "lime"
    assert get_operator("unknown_sys") == "unknown_sys"

    vid = make_virtual_station_id("veo-nyc", "882a100d63fffff")
    assert vid == "veo-nyc:882a100d63fffff"
    assert is_virtual_station_id(vid) is True
    assert is_virtual_station_id(vid, "veo-nyc") is True
    assert is_virtual_station_id("66de1234-0001") is False

    assert is_in_depot(DEPOT_LAT, DEPOT_LON) is True
    # ~150m north of depot
    far_lat = DEPOT_LAT + 0.00135
    assert haversine_m(DEPOT_LAT, DEPOT_LON, far_lat, DEPOT_LON) > 100.0
    assert is_in_depot(far_lat, DEPOT_LON) is False

    assert resolve_virtual_station_district("veo-nyc", 40.7) == "Bronx"
    assert resolve_virtual_station_district("veo-nyq", 40.9) == "Queens"
    assert resolve_virtual_station_district("lime_new_york", 40.79) == "Bronx"
    assert resolve_virtual_station_district("lime_new_york", 40.7899) == "Queens"
    assert resolve_virtual_station_district("other", 40.75) == "Không rõ"


@pytest.mark.parametrize(
    "is_disabled,is_reserved,rng,expected",
    [
        (True, False, 10000.0, False),
        (False, True, 10000.0, False),
        (False, False, 0.0, False),
        (False, False, -1.0, False),
        (False, False, None, True),
        (False, False, 4999.9, True),
    ],
)
def test_is_vehicle_available(is_disabled, is_reserved, rng, expected):
    assert is_vehicle_available(is_disabled, is_reserved, rng) is expected


@pytest.mark.parametrize(
    "rng,expected",
    [
        (None, False),
        (0, False),
        (-1, False),
        (4999, True),
        (4999.9, True),
        (5000.0, False),
        (10000.0, False),
    ],
)
def test_is_low_battery_range(rng, expected):
    assert is_low_battery_range(rng) is expected


def test_normalize_free_bike_veo_strips_rental_uris_and_fills_last_reported():
    feed = {
        "version": "2.2",
        "last_updated": 1766408400,
        "ttl": 0,
        "data": {
            "bikes": [
                {
                    "bike_id": "veo-1",
                    "lat": 40.888,
                    "lon": -73.842,
                    "is_reserved": False,
                    "is_disabled": False,
                    "vehicle_type_id": "3",
                    "current_range_meters": 4500.0,
                    "last_reported": 0,
                    "rental_uris": {"android": "https://example.com"},
                    "custom_field": "kept",
                },
                {
                    # Missing both bike_id and vehicle_id -> skipped
                    "lat": 40.888,
                    "lon": -73.842,
                    "is_reserved": False,
                    "is_disabled": False,
                },
            ]
        },
    }
    rows = normalize_free_bike(feed, "veo-nyc", vehicle_type_map={"3": "scooter"})
    assert len(rows) == 1
    r = rows[0]
    assert r.operator == "veo"
    assert r.bike_id == "veo-1"
    assert r.vehicle_id == "veo-1"
    assert r.vehicle_type == "scooter"
    assert r.feed_last_updated == datetime.fromtimestamp(1766408400, tz=timezone.utc)
    assert r.last_reported == r.feed_last_updated
    assert "rental_uris" not in r.extra
    assert r.extra["custom_field"] == "kept"


def test_normalize_free_bike_gbfs_v3_vehicles_and_direct_model():
    feed = {
        "version": "3.0",
        "last_updated": "2026-12-22T13:00:00Z",
        "data": {
            "vehicles": [
                {
                    "vehicle_id": "v3-123",
                    "lat": 40.85,
                    "lon": -73.87,
                    "is_reserved": False,
                    "is_disabled": False,
                    "vehicle_type": "electric_bike",
                }
            ]
        },
    }
    rows = normalize_free_bike(feed, "lime_new_york")
    assert len(rows) == 1
    assert rows[0].bike_id == "v3-123"
    assert rows[0].vehicle_id == "v3-123"
    assert rows[0].vehicle_type == "electric_bike"
    assert rows[0].operator == "lime"

    direct = FreeBikeStatus(
        system_id="veo-nyc",
        vehicle_id="v3-direct",
        snapshot_ts=datetime.now(timezone.utc),
        lat=40.85,
        lon=-73.87,
        is_reserved=False,
        is_disabled=False,
        source_version="3.0",
        ingest_ts=datetime.now(timezone.utc),
    )
    assert direct.bike_id == "v3-direct"
    assert direct.vehicle_id == "v3-direct"


def test_free_bike_envelope_key_and_parse_roundtrip():
    feed = {
        "version": "2.2",
        "last_updated": 1766408400,
        "ttl": 0,
        "data": {
            "bikes": [
                {
                    "bike_id": "abc-123",
                    "lat": 40.888,
                    "lon": -73.842,
                    "is_reserved": False,
                    "is_disabled": False,
                    "rental_uris": {"ios": "https://example.com"},
                }
            ]
        },
    }
    bike = normalize_free_bike(feed, "veo-nyc")[0]
    env = FreeBikeStatusEnvelope.build(feed, bike)
    assert env.key() == "veo-nyc:abc-123"
    assert ":None" not in env.key()

    parsed = parse_envelope(env.model_dump_json())
    assert isinstance(parsed, FreeBikeStatusEnvelope)
    assert parsed.payload.vehicle_id == "abc-123"
    assert "rental_uris" not in parsed.payload.extra


def test_parse_legacy_vehicle_status_jsonl():
    legacy_line = json.dumps(
        {
            "schema_version": "1.0",
            "record_type": "free_bike_status",
            "system_id": "veo-nyc",
            "source_version": "2.2",
            "source_last_updated": "2026-12-14T15:10:50Z",
            "source_ttl": 0,
            "fetched_at": "2026-12-14T15:10:51.935729Z",
            "payload": {
                "system_id": "veo-nyc",
                "bike_id": "43c7a161-8e46-586e-a214-18ea582706d1",
                "snapshot_ts": "2026-12-14T15:10:50Z",
                "last_reported": None,
                "lat": 40.89811,
                "lon": -73.862591,
                "is_reserved": False,
                "is_disabled": False,
                "vehicle_type_id": "3",
                "current_range_meters": 30040.0,
                "station_id": None,
                "pricing_plan_id": "151",
                "extra": {"rental_uris": {"android": "https://example.com"}},
                "source_version": "2.2",
                "ingest_ts": "2026-12-14T15:10:51.925026Z",
            },
        }
    )
    parsed = parse_envelope(legacy_line)
    assert isinstance(parsed, FreeBikeStatusEnvelope)
    assert parsed.key() == "veo-nyc:43c7a161-8e46-586e-a214-18ea582706d1"
    assert parsed.payload.vehicle_id == "43c7a161-8e46-586e-a214-18ea582706d1"

    sample_path = Path("out/vehicle.status.veo-nyc.jsonl")
    if sample_path.exists():
        first_line = sample_path.read_text(encoding="utf-8").splitlines()[0]
        parsed_file = parse_envelope(first_line)
        assert isinstance(parsed_file, FreeBikeStatusEnvelope)
        assert ":None" not in parsed_file.key()


def test_station_status_and_info_virtual_and_backward_compat():
    now = datetime.now(timezone.utc)
    virtual = StationStatus(
        system_id="veo-nyc",
        operator="veo",
        station_id="veo-nyc:882a100d63fffff",
        h3_cell="882a100d63fffff",
        is_virtual=True,
        snapshot_ts=now,
        last_reported=now,
        num_bikes_available=14,
        num_docks_available=None,
        low_battery_count=3,
        low_battery_ratio=0.2143,
        is_installed=True,
        is_renting=True,
        is_returning=False,
        source_version="2.2",
        ingest_ts=now,
    )
    assert virtual.num_docks_available is None
    assert virtual.is_virtual is True
    assert virtual.low_battery_ratio == 0.2143

    real_status_feed = {
        "version": "2.2",
        "last_updated": 1766408400,
        "data": {
            "stations": [
                {
                    "station_id": "123",
                    "num_bikes_available": 5,
                    "num_docks_available": 7,
                    "is_installed": 1,
                    "is_renting": 1,
                    "is_returning": 1,
                }
            ]
        },
    }
    real_rows = normalize_status(real_status_feed, "lyft_nyc")
    assert len(real_rows) == 1
    assert real_rows[0].operator == "citibike"
    assert real_rows[0].is_virtual is False
    assert real_rows[0].num_docks_available == 7

    info_feed = {
        "version": "2.2",
        "data": {
            "stations": [
                {
                    "station_id": "123",
                    "name": "W 42 St",
                    "lat": 40.75,
                    "lon": -73.99,
                    "capacity": 20,
                }
            ]
        },
    }
    info_rows = normalize_information(info_feed, "lyft_nyc")
    assert len(info_rows) == 1
    assert info_rows[0].operator == "citibike"
    assert info_rows[0].is_virtual is False
    assert info_rows[0].h3_cell is None
