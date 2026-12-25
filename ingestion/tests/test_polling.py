import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from ingestion.const import get_enabled_systems
from ingestion.monitoring import StationCoverageTracker, detect_gbfs_schema_drift
from ingestion.polling import (
    COVERAGE_TRACKER,
    MIN_INTERVAL,
    VEHICLE_TYPE_MAPS,
    FeedTask,
    RateLimitError,
    WeatherTask,
    fetch_json,
    find_feeds,
    run_feed_task,
    run_weather_task,
)


class DummySink:
    def __init__(self):
        self.sent = []
        self.dlq = []

    def send(self, topic, key, records):
        self.sent.append((topic, key, list(records)))

    def send_to_dlq(self, records):
        self.dlq.extend(records)


def _mock_response(status_code=200, payload=None, headers=None, url="https://example.com/feed.json"):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.url = url
    raw = json.dumps(payload or {}).encode("utf-8")
    resp.content = raw
    resp.json.return_value = payload or {}
    if status_code >= 400:
        import requests
        resp.raise_for_status.side_effect = requests.HTTPError(f"{status_code}", response=resp)
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_fetch_json_429_with_retry_after():
    session = MagicMock()
    session.get.return_value = _mock_response(status_code=429, headers={"Retry-After": "42"})
    with pytest.raises(RateLimitError) as exc_info:
        fetch_json(session, "https://example.com/station_status.json")
    assert exc_info.value.retry_after == 42.0


def test_run_feed_task_respects_429_retry_after():
    session = MagicMock()
    session.get.return_value = _mock_response(status_code=429, headers={"Retry-After": "35"})
    sink = DummySink()
    task = FeedTask(
        system={"system_id": "nyc", "url": "https://example.com/gbfs.json"},
        feed_name="station_status",
        url="https://example.com/station_status.json",
    )
    wait = run_feed_task(session, sink, task, [task])
    assert wait == 35.0
    assert task.failures == 1
    assert task.url is not None  # không xóa URL khi mới bị 429
    health = COVERAGE_TRACKER.summary()["nyc"]
    assert health["rate_limit_count"] == 1
    assert health["error_count"] == 0


def test_detect_gbfs_schema_drift():
    good_feed = {
        "version": "2.3",
        "data": {
            "stations": [
                {
                    "station_id": "s1",
                    "num_bikes_available": 5,
                    "num_docks_available": 10,
                    "is_installed": 1,
                    "is_renting": 1,
                    "is_returning": 1,
                    "last_reported": 1700000000,
                    "extra_col": "new",
                }
            ]
        },
    }
    res_ok = detect_gbfs_schema_drift("station_status", good_feed)
    assert res_ok["has_drift"] is False
    assert res_ok["extra_fields"] == ["extra_col"]

    bad_feed = {"version": "3.0", "data": {"stations": [{"station_id": "s1"}]}}
    res_bad = detect_gbfs_schema_drift("station_status", bad_feed)
    assert res_bad["has_drift"] is True
    assert "num_bikes_available" in res_bad["missing_fields"]

    for identifier in ("bike_id", "vehicle_id"):
        free_bike_feed = {
            "version": "3.0" if identifier == "vehicle_id" else "2.2",
            "data": {
                "vehicles": [{
                    identifier: "v1",
                    "lat": 40.7,
                    "lon": -74.0,
                    "is_reserved": False,
                    "is_disabled": False,
                }]
            },
        }
        free_bike_result = detect_gbfs_schema_drift("free_bike_status", free_bike_feed)
        assert free_bike_result["has_drift"] is False
        assert not {"bike_id", "vehicle_id"}.intersection(free_bike_result["missing_fields"])


def test_station_coverage_tracker(tmp_path: Path):
    tracker = StationCoverageTracker()
    tracker.update_information("nyc", ["s1", "s2", "s3", "s4"])
    cov = tracker.update_status("nyc", ["s1", "s2", "s3"], last_updated=1700000000)
    assert cov.coverage_pct == 75.0
    assert cov.missing_stations == ["s4"]
    assert cov.last_record_count == 3
    out = tracker.export_report(tmp_path / "coverage.json")
    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["systems"]["nyc"]["coverage_pct"] == 75.0


def test_vehicle_coverage_errors_latency_and_export(tmp_path: Path):
    tracker = StationCoverageTracker()
    feed_updated = datetime(2026, 12, 22, 1, 0, tzinfo=timezone.utc)
    fetched_at = feed_updated + timedelta(seconds=3.2)

    cov = tracker.update_vehicles(
        "veo-nyc",
        count=1350,
        feed_last_updated=feed_updated,
        fetched_at=fetched_at,
    )
    tracker.record_error("veo-nyc", "temporary network failure")
    tracker.record_error("veo-nyc", "429 Too Many Requests", is_rate_limit=True)

    assert cov.feed_type == "vehicle"
    assert cov.last_record_count == 1350
    assert cov.last_latency_s == pytest.approx(3.2)
    assert cov.last_latency_s >= 0
    assert cov.error_count == 1
    assert cov.rate_limit_count == 1
    assert cov.last_success_at == fetched_at.isoformat()

    out = tracker.export_report(tmp_path / "vehicle-coverage.json")
    data = json.loads(out.read_text(encoding="utf-8"))
    vehicle = data["systems"]["veo-nyc"]
    assert vehicle["feed_type"] == "vehicle"
    assert vehicle["last_record_count"] == 1350
    assert vehicle["last_latency_s"] == pytest.approx(3.2)
    assert vehicle["error_count"] == 1
    assert vehicle["rate_limit_count"] == 1
    assert "veo-nyc" in tracker.format_table()


def test_find_feeds_v2_and_v3():
    v2 = {"data": {"en": {"feeds": [{"name": "station_status", "url": "https://a/ss.json"}]}}}
    v3 = {"data": {"feeds": [{"name": "station_status", "url": "https://b/ss.json"}]}}
    assert find_feeds(v2) == {"station_status": "https://a/ss.json"}
    assert find_feeds(v3) == {"station_status": "https://b/ss.json"}


def test_run_feed_task_end_to_end_and_dlq():
    gbfs_index = {"data": {"en": {"feeds": [{"name": "station_status", "url": "https://ex/ss.json"}]}}}
    ss_payload = {
        "last_updated": 1700000100,
        "ttl": 15,
        "data": {
            "stations": [
                {
                    "station_id": "s1",
                    "num_bikes_available": 4,
                    "num_docks_available": 6,
                    "is_installed": 1,
                    "is_renting": 1,
                    "is_returning": 1,
                    "last_reported": 1700000090,
                }
            ]
        },
    }
    session = MagicMock()
    session.get.side_effect = [
        _mock_response(200, gbfs_index, url="https://ex/gbfs.json"),
        _mock_response(200, ss_payload, url="https://ex/ss.json"),
    ]
    sink = DummySink()
    task = FeedTask(system={"system_id": "nyc", "url": "https://ex/gbfs.json"}, feed_name="station_status")
    wait = run_feed_task(session, sink, task, [task])
    assert wait == 60  # EXT-02: enforce max(ttl, 60)
    assert len(sink.sent) == 1
    assert sink.sent[0][0] == "station.status"
    assert task.last_updated == 1700000100

    # Gửi snapshot lỗi cấu trúc -> vào DLQ
    bad_payload = {"last_updated": 1700000200, "ttl": 10, "data": {}}
    session.get.side_effect = [_mock_response(200, bad_payload, url="https://ex/ss.json")]
    wait_bad = run_feed_task(session, sink, task, [task])
    assert wait_bad == 60  # EXT-02: enforce max(ttl, 60)
    assert len(sink.dlq) == 1


def test_run_weather_task_429():
    session = MagicMock()
    session.get.return_value = _mock_response(status_code=429, headers={"Retry-After": "120"})
    sink = DummySink()
    task = WeatherTask(location={"location_id": "nyc", "latitude": 40.71, "longitude": -74.0})
    wait = run_weather_task(session, sink, task)
    assert wait == max(MIN_INTERVAL, 120.0)
    assert task.failures == 1


def test_get_enabled_systems_includes_lime_by_default(monkeypatch):
    monkeypatch.delenv("ENABLED_SYSTEMS", raising=False)
    monkeypatch.delenv("ENABLE_LIME", raising=False)

    default_systems = get_enabled_systems()
    default_ids = [s["system_id"] for s in default_systems]
    assert default_ids == ["lyft_nyc", "lime_new_york", "veo-nyc", "veo-nyq"]
    assert "bird-new-york" not in default_ids
    assert dict((s["system_id"], s["feeds"]) for s in default_systems) == {
        "lyft_nyc": ("station_status", "station_information"),
        "lime_new_york": ("free_bike_status", "station_status", "station_information"),
        "veo-nyc": ("free_bike_status",),
        "veo-nyq": ("free_bike_status",),
    }

    lime_cfg = next(s for s in default_systems if s["system_id"] == "lime_new_york")
    assert lime_cfg["feeds"] == ("free_bike_status", "station_status", "station_information")


def test_run_feed_task_enforces_min_60s_for_ttl_zero():
    gbfs_index = {"data": {"en": {"feeds": [{"name": "free_bike_status", "url": "https://ex/fb.json"}]}}}
    fb_payload = {
        "last_updated": 1700000300,
        "ttl": 0,
        "data": {
            "bikes": [
                {
                    "bike_id": "v1",
                    "lat": 40.85,
                    "lon": -73.88,
                    "is_reserved": False,
                    "is_disabled": False,
                }
            ]
        },
    }
    session = MagicMock()
    session.get.side_effect = [
        _mock_response(200, gbfs_index, url="https://ex/gbfs.json"),
        _mock_response(200, fb_payload, url="https://ex/fb.json"),
    ]
    sink = DummySink()
    task = FeedTask(system={"system_id": "veo-nyc", "url": "https://ex/gbfs.json"}, feed_name="free_bike_status")
    wait = run_feed_task(session, sink, task, [task])
    assert wait >= 60
    assert len(sink.sent) == 1
    assert sink.sent[0][0] == "vehicle.status"


def test_run_feed_task_free_bike_uses_vehicle_types_map_and_drops_rental_uris():
    VEHICLE_TYPE_MAPS.pop("veo-nyc", None)
    gbfs_index = {
        "data": {
            "en": {
                "feeds": [
                    {"name": "free_bike_status", "url": "https://ex/fb.json"},
                    {"name": "vehicle_types", "url": "https://ex/vt.json"},
                ]
            }
        }
    }
    vt_payload = {
        "data": {
            "vehicle_types": [
                {"vehicle_type_id": "3", "form_factor": "scooter"},
                {"vehicle_type_id": "4", "form_factor": "bicycle"},
            ]
        }
    }
    fb_payload = {
        "last_updated": 1700000400,
        "ttl": 0,
        "data": {
            "bikes": [
                {
                    "bike_id": "b-1",
                    "lat": 40.85,
                    "lon": -73.88,
                    "is_reserved": False,
                    "is_disabled": False,
                    "vehicle_type_id": "3",
                    "current_range_meters": 4500.0,
                    "rental_uris": {"android": "https://veo/app"},
                }
            ]
        },
    }
    session = MagicMock()
    session.get.side_effect = [
        _mock_response(200, gbfs_index, url="https://ex/gbfs.json"),
        _mock_response(200, vt_payload, url="https://ex/vt.json"),
        _mock_response(200, fb_payload, url="https://ex/fb.json"),
    ]
    sink = DummySink()
    task = FeedTask(system={"system_id": "veo-nyc", "url": "https://ex/gbfs.json"}, feed_name="free_bike_status")
    wait = run_feed_task(session, sink, task, [task])
    assert wait == 60
    assert len(sink.sent) == 1
    env = sink.sent[0][2][0]
    assert env.payload.vehicle_type == "scooter"
    assert env.payload.operator == "veo"
    assert "rental_uris" not in env.payload.extra
    assert COVERAGE_TRACKER.summary()["veo-nyc"]["feed_type"] == "vehicle"
    assert COVERAGE_TRACKER.summary()["veo-nyc"]["last_record_count"] == 1

    # Khi vehicle_types lỗi HTTP -> poller vẫn chạy bình thường với fallback "unknown"
    VEHICLE_TYPE_MAPS.pop("veo-nyq", None)
    session.get.side_effect = [
        _mock_response(200, gbfs_index, url="https://ex/gbfs.json"),
        _mock_response(500, {}, url="https://ex/vt.json"),
        _mock_response(200, fb_payload, url="https://ex/fb.json"),
    ]
    task_nyq = FeedTask(system={"system_id": "veo-nyq", "url": "https://ex/gbfs.json"}, feed_name="free_bike_status")
    wait_nyq = run_feed_task(session, sink, task_nyq, [task_nyq])
    assert wait_nyq == 60
    assert sink.sent[-1][2][0].payload.vehicle_type == "unknown"
