"""Unit test cho phần Serving không cần ClickHouse/Kafka.

    python -m pytest serving/tests/test_serving_units.py -q
"""
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import pytest

from serving.boostrap.district import UNKNOWN, district_from_coords, resolve_district
from serving.monitoring.metrics_exporter import SpeedLogTail, spark_checkpoint_offsets, speed_rows

ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------- district
@pytest.mark.parametrize("name,lat,lon,expected", [
    ("Broadway & W 41 St", 40.75514, -73.98658, "Manhattan"),
    ("Park Pl & Carlton Ave", 40.677358, -73.97211, "Brooklyn"),
    ("Greenpoint (Brooklyn)", 40.7300, -73.9550, "Brooklyn"),
    ("Hunters Point (Queens)", 40.7420, -73.9570, "Queens"),
    ("Astoria (Queens)", 40.7750, -73.9250, "Queens"),
    ("Mott Haven (Bronx)", 40.8080, -73.9250, "Bronx"),
    ("Upper East Side", 40.7680, -73.9550, "Manhattan"),
    ("4 St & River St (Hoboken)", 40.7408, -74.0274, "New Jersey"),
    ("St George (Staten Island)", 40.6430, -74.0760, "Staten Island"),
])
def test_district_from_coords_known_places(name, lat, lon, expected):
    assert district_from_coords(lat, lon) == expected, name


def test_district_outside_nyc_or_missing():
    assert district_from_coords(48.85, 2.35) == UNKNOWN
    assert district_from_coords(None, -73.9) == UNKNOWN


def test_resolve_district_priority():
    # Tên có tiền tố quận thắng tọa độ
    assert resolve_district("[Queens] 164th St", None, 40.80, -73.90) == ("Queens", "name")
    # region_id của Citi Bike thắng tọa độ
    assert resolve_district("Port Liberte", "70", 40.689, -74.076) == ("Jersey City", "region")
    assert resolve_district("4 St & Grand St", "311", 40.742, -74.035) == ("Hoboken", "region")
    assert resolve_district("Broadway & W 41 St", "71", 40.755, -73.987) == ("Manhattan", "coords")


def test_district_accuracy_on_labelled_lime_stations():
    """Trạm Lime có tên dạng "[Bronx] ..."; tọa độ phải cho cùng quận với nhãn ở ít nhất 99% trạm."""
    path = ROOT / "static_data" / "station.info.lime_new_york.jsonl"
    if not path.exists():
        pytest.skip("Không có static_data")
    ok = total = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        p = json.loads(line)["payload"]
        m = re.match(r"\[(.*?)\]", p["name"])
        if not m:
            continue
        total += 1
        ok += district_from_coords(p["lat"], p["lon"]) == m.group(1)
    assert total > 100
    assert ok / total >= 0.99


# ---------------------------------------------------------------- metrics exporter
def test_spark_checkpoint_offsets_reads_latest_batch(tmp_path):
    off = tmp_path / "job_a_console" / "station_status" / "offsets"
    off.mkdir(parents=True)
    (off / "3").write_text('v1\n{"batchWatermarkMs":0}\n{"station.status":{"0":1,"1":1}}\n')
    (off / "12").write_text('v1\n{"batchWatermarkMs":0}\n{"station.status":{"0":100,"1":50}}\n')
    (off / ".12.crc").write_text("x")
    assert spark_checkpoint_offsets(tmp_path) == {
        "job_a_console/station_status": {"station.status": {0: 100, 1: 50}}}


def test_spark_checkpoint_offsets_missing_dir(tmp_path):
    assert spark_checkpoint_offsets(tmp_path / "khong-co") == {}


def test_speed_rows_flattens_cycle_metrics():
    rec = {"emitted_at": "2026-12-17T01:00:00+00:00",
           "coverage": {"reporting_stations": 3000, "reporting_ratio": 0.82,
                        "by_system": {"lyft_nyc": {"reporting": 2000, "known": 2521}}},
           "quality": {"input_rows": 3100, "valid_rows": 3000},
           "latency_ms": {"p50": 800, "p95": 1900, "max": None}}
    rows = speed_rows([rec], datetime.now(timezone.utc))
    got = {(r["metric"], r["label"]): r["value"] for r in rows}
    assert got[("reporting_ratio", "")] == 0.82
    assert got[("e2e_latency_p95_ms", "")] == 1900
    assert got[("reporting", "lyft_nyc")] == 2000
    assert ("e2e_latency_max_ms", "") not in got  # None thì bỏ qua
    assert all(r["ts"] == datetime(2026, 12, 17, 1, tzinfo=timezone.utc) for r in rows)


def test_speed_log_tail_reads_only_new_lines(tmp_path):
    log = tmp_path / "metrics_log.jsonl"
    log.write_text('{"a": 1}\n')
    tail = SpeedLogTail(log)  # bắt đầu từ cuối file
    assert tail.read_new() == []
    with open(log, "a") as f:
        f.write('{"a": 2}\nkhông phải json\n')
    assert tail.read_new() == [{"a": 2}]
    log.write_text('{"a": 3}\n')  # file bị xoay vòng (nhỏ hơn vị trí đã đọc)
    assert tail.read_new() == [{"a": 3}]


# ---------------------------------------------------------------- DDL
def test_ddl_table_names_match_writers():
    """Tên bảng trong DDL phải khớp tên mà Speed, ch_writer và dashboard dùng."""
    ddl = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "serving/clickhouse/init").glob("*.sql"))
    tables = set(re.findall(r"CREATE (?:TABLE|VIEW|OR REPLACE VIEW|MATERIALIZED VIEW)(?: IF NOT EXISTS)? bigdata\.(\w+)", ddl))
    for name in ("station_latest", "weather_latest", "station_status_rt", "station_flow_rt", "alerts_log",
                 "dim_station", "station_flow_batch", "batch_watermark", "station_district",
                 "pipeline_metrics", "v_station_flow_hourly", "v_dim_station"):
        assert name in tables, name
    assert not any("lastest" in t for t in tables)
    assert ";" not in "".join(l for l in ddl.splitlines() if l.strip().startswith("--")), \
        "apply_ddl tách câu theo dấu chấm phẩy: không viết dấu này trong chú thích"


def test_dashboards_reference_existing_tables():
    ddl = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "serving/clickhouse/init").glob("*.sql"))
    tables = set(re.findall(r"bigdata\.(\w+)", ddl))
    for f in (ROOT / "serving/grafana/dashboards").glob("*.json"):
        used = set(re.findall(r"bigdata\.(\w+)", f.read_text(encoding="utf-8")))
        assert used <= tables, f"{f.name} dùng bảng không có trong DDL: {used - tables}"
