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


def test_resolve_district_dockless_system_rules():
    assert resolve_district("anything", None, 40.70, -74.0, system_id="veo-nyc") == ("Bronx", "system_id")
    assert resolve_district("anything", None, 40.90, -73.8, system_id="veo-nyq") == ("Queens", "system_id")
    assert resolve_district("Lime virtual cell", None, 40.79, -73.9, system_id="lime_new_york") == ("Bronx", "lime_lat")
    assert resolve_district("Lime virtual cell", None, 40.789, -73.9, system_id="lime_new_york") == ("Queens", "lime_lat")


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


def test_multimodal_ddl_and_migration_contract():
    realtime = (ROOT / "serving/clickhouse/init/010_realtime.sql").read_text(encoding="utf-8")
    batch = (ROOT / "serving/clickhouse/init/020_batch.sql").read_text(encoding="utf-8")
    serving = (ROOT / "serving/clickhouse/init/040_serving.sql").read_text(encoding="utf-8")
    migration = (ROOT / "serving/clickhouse/migrations/001_multimodal_extension.sql").read_text(encoding="utf-8")

    for table in ("station_latest", "station_status_rt"):
        body = re.search(rf"CREATE TABLE IF NOT EXISTS bigdata\.{table}\s*\((.*?)\n\)", realtime, re.S).group(1)
        assert re.search(r"num_docks_available\s+Nullable\(UInt16\)", body)
        for column in ("operator", "h3_cell", "is_virtual", "low_battery_count", "low_battery_ratio"):
            assert column in body
    batch_body = re.search(r"CREATE TABLE IF NOT EXISTS bigdata\.station_flow_batch\s*\((.*?)\n\)", batch, re.S).group(1)
    for column in ("operator", "h3_cell", "is_virtual", "low_battery_count", "low_battery_ratio"):
        assert column in batch_body
    dim_body = re.search(r"CREATE TABLE IF NOT EXISTS bigdata\.dim_station\s*\((.*?)\n\)", realtime, re.S).group(1)
    for column in ("operator", "h3_cell", "is_virtual"):
        assert column in dim_body
    for column in ("h3_cell", "is_virtual"):
        assert re.search(rf"s\.{column}\s+AS\s+{column}", serving)
    assert "s.system_id = 'lime_new_york', 'lime'" in serving
    assert "startsWith(s.system_id, 'veo-'), 'veo'" in serving
    assert "ADD COLUMN IF NOT EXISTS" in migration
    assert ";" not in "".join(line for line in migration.splitlines() if line.lstrip().startswith("--"))


def test_dashboards_reference_existing_tables():
    ddl = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "serving/clickhouse/init").glob("*.sql"))
    tables = set(re.findall(r"bigdata\.(\w+)", ddl))
    for f in (ROOT / "serving/grafana/dashboards").glob("*.json"):
        used = set(re.findall(r"bigdata\.(\w+)", f.read_text(encoding="utf-8")))
        assert used <= tables, f"{f.name} dùng bảng không có trong DDL: {used - tables}"


def test_alert_rules_telegram_citibike_only():
    import yaml

    rules_path = ROOT / "serving/grafana/provisioning/alerting/rules.yaml"
    data = yaml.safe_load(rules_path.read_text(encoding="utf-8"))
    found = {}
    for group in data.get("groups", []):
        for rule in group.get("rules", []):
            uid = rule.get("uid")
            if uid in ("fg5nyjk4udcsgc", "bg5nz9da5oc1sf"):
                raw_sql = rule["data"][0]["model"]["rawSql"]
                found[uid] = raw_sql

    assert set(found.keys()) == {"fg5nyjk4udcsgc", "bg5nz9da5oc1sf"}
    for uid, raw_sql in found.items():
        assert "system_id = 'lyft_nyc'" in raw_sql, f"Rule {uid} thiếu bộ lọc system_id = 'lyft_nyc'"


def test_v_station_flow_hourly_exposes_multimodal_cols():
    sql = (ROOT / "serving/clickhouse/init/040_serving.sql").read_text(encoding="utf-8")
    view_sql = sql.split("CREATE OR REPLACE VIEW bigdata.v_station_flow_hourly AS", 1)[1]
    for col in ("operator", "h3_cell", "is_virtual", "low_battery_count", "low_battery_ratio"):
        assert col in view_sql, f"v_station_flow_hourly thiếu cột {col}"


def test_multimodal_map_dashboard_structure():
    dashboard_path = (
        Path(__file__).resolve().parents[1]
        / "grafana"
        / "dashboards"
        / "multimodal_map.json"
    )
    assert dashboard_path.exists(), "multimodal_map.json chưa được tạo"
    data = json.loads(dashboard_path.read_text(encoding="utf-8"))
    assert data.get("uid") == "multimodal-map"
    var_names = {v.get("name") for v in data.get("templating", {}).get("list", [])}
    assert {"operator", "district", "system_id", "vehicle_type"}.issubset(var_names)
    panel_types = [p.get("type") for p in data.get("panels", [])]
    assert panel_types.count("geomap") >= 2
    assert "table" in panel_types
    assert "stat" in panel_types
    assert any(p.get("title") == "Tổng số xe Lime (lime_new_york)" for p in data.get("panels", []))


def test_operator_dashboards_keep_systems_separate():
    dashboard_dir = ROOT / "serving/grafana/dashboards"
    data = json.loads((dashboard_dir / "my-dashboard.json").read_text(encoding="utf-8"))
    heatmap = next(p for p in data["panels"] if p["title"].startswith("Lượt thuê theo trạm"))
    sql = heatmap["targets"][0]["rawSql"]
    assert "(system_id, station_id) IN (" in sql
    assert "GROUP BY time, system_id, station_id" in sql

    regions = json.loads((dashboard_dir / "region_operator_comparison.json").read_text(encoding="utf-8"))
    by_region = next(p for p in regions["panels"] if p["title"].startswith("Mức biến động"))
    sql = by_region["targets"][0]["rawSql"]
    assert "d.operator AS operator" in sql
    assert "GROUP BY time, operator, region" in sql


def test_grafana_weather_query_matches_weather_latest_schema():
    dashboard = json.loads(
        (ROOT / "serving/grafana/dashboards/region_operator_comparison.json")
        .read_text(encoding="utf-8")
    )
    weather_query = next(
        target["rawSql"]
        for panel in dashboard["panels"]
        for target in panel.get("targets", [])
        if "bigdata.weather_latest" in target.get("rawSql", "")
    )
    ddl = (ROOT / "serving/clickhouse/init/010_realtime.sql").read_text(encoding="utf-8")
    weather_table = re.search(
        r"CREATE TABLE IF NOT EXISTS bigdata\.weather_latest\s*\((.*?)\n\)", ddl, re.S
    ).group(1)
    columns = set(re.findall(r"^\s{4}([a-zA-Z_]\w*)\s+", weather_table, re.M))
    referenced = {"time", "location_id", "data_type", "temperature_2m", "precipitation"}
    assert referenced <= columns
    assert "toTimeZone(time, 'America/New_York')" in weather_query
    assert "forecast_ts" not in weather_query


def test_region_operator_timeseries_uses_bucket_without_aggregate_alias_collision():
    dashboard = json.loads(
        (ROOT / "serving/grafana/dashboards/region_operator_comparison.json")
        .read_text(encoding="utf-8")
    )
    panel = next(panel for panel in dashboard["panels"] if panel.get("id") == 1)
    sql = panel["targets"][0]["rawSql"]
    assert "bucket AS time" in sql
    assert "max(event_ts) AS event_ts" not in sql
    assert "WHERE $__timeFilter(event_ts)" in sql


def test_grafana_cluster_feature_query_matches_ml_schema():
    dashboard = json.loads(
        (ROOT / "serving/grafana/dashboards/ml_forecast_clusters.json")
        .read_text(encoding="utf-8")
    )
    feature_query = next(
        target["rawSql"]
        for panel in dashboard["panels"]
        for target in panel.get("targets", [])
        if "avg(c.feats['avg_occupancy'])" in target.get("rawSql", "")
    )
    ddl = (ROOT / "serving/clickhouse/init/030_ml.sql").read_text(encoding="utf-8")
    cluster_table = re.search(
        r"CREATE TABLE IF NOT EXISTS bigdata\.station_cluster_batch\s*\((.*?)\n\)", ddl, re.S
    ).group(1)
    columns = set(re.findall(r"^\s{4}([a-zA-Z_]\w*)\s+", cluster_table, re.M))
    assert "features" in columns
    assert "argMax(features, computed_at) AS feats" in feature_query


def test_dashboard_clickhouse_final_alias_order_is_valid():
    for path in (ROOT / "serving/grafana/dashboards").glob("*.json"):
        dashboard = json.loads(path.read_text(encoding="utf-8"))
        for panel in dashboard.get("panels", []):
            for target in panel.get("targets", []):
                sql = target.get("rawSql", "")
                assert not re.search(r"\bFROM\s+bigdata\.\w+\s+FINAL\s+AS\s+\w+", sql, re.I), (
                    path.name, panel.get("title")
                )
