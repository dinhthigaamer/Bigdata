"""Kiểm thử tự động cho BAT-T6 (forecast_features và gold_to_clickhouse)."""
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from batch.config import BatchConfig, ClickHouseBatchConfig, KafkaConfig, S3Config, StorageLayout
from batch.forecast_features import FEATURE_COLUMNS, build_forecast_features_for_date, run_forecast_features
from batch.gold_to_clickhouse import publish_forecast_features_to_clickhouse, publish_gold_to_clickhouse
from batch.storage import ensure_local_layout


def _make_local_cfg(tmp_dir: str) -> BatchConfig:
    cfg = BatchConfig(
        s3=S3Config(),
        storage=StorageLayout(backend="local", local_root=Path(tmp_dir) / "data"),
        kafka=KafkaConfig(),
        clickhouse=ClickHouseBatchConfig(),
    )
    ensure_local_layout(cfg)
    return cfg


class _FakeClickHouseWriter:
    def __init__(self) -> None:
        self.flow_batches: list[list[dict]] = []
        self.feature_batches: list[list[dict]] = []
        self.inserts: list[tuple[str, list[dict]]] = []

    def write_flow_batch(self, rows) -> int:
        batch = list(rows)
        self.flow_batches.append(batch)
        return len(batch)

    def write_forecast_features(self, rows) -> int:
        batch = list(rows)
        self.feature_batches.append(batch)
        return len(batch)

    def insert_rows(self, table: str, rows) -> int:
        batch = list(rows)
        self.inserts.append((table, batch))
        return len(batch)

    def close(self) -> None:
        pass


class BatT6Tests(unittest.TestCase):
    def test_forecast_features_causal_lags_weather_asof_and_labels(self) -> None:
        base_ts = datetime(2026, 11, 10, 10, 0, tzinfo=timezone.utc)
        # 25 mốc cách nhau đúng 5 phút từ 10:00 đến 12:00: số xe = 20 + k
        status_rows = []
        for k in range(25):
            ts = base_ts + timedelta(minutes=5 * k)
            status_rows.append({
                "system_id": "lyft_nyc",
                "station_id": "st-1",
                "last_reported": ts,
                "snapshot_ts": ts,
                "event_date": "2026-11-10",
                "num_bikes_available": 20 + k,
                "num_bikes_disabled": 0,
                "num_docks_available": 20 - k if k <= 20 else 0,
                "num_docks_disabled": 0,
                "num_ebikes_available": 5,
            })

        status_df = pd.DataFrame(status_rows)
        info_df = pd.DataFrame([{
            "system_id": "lyft_nyc",
            "station_id": "st-1",
            "name": "NYC Station 1",
            "region_id": "71",
            "capacity": 40,
            "updated_at": base_ts,
        }])
        weather_df = pd.DataFrame([
            {
                "location_id": "nyc",
                "time": datetime(2026, 11, 10, 10, 0, tzinfo=timezone.utc),
                "fetch_time": datetime(2026, 11, 10, 10, 0, tzinfo=timezone.utc),
                "data_type": "observed",
                "temperature_2m": 15.0,
                "relative_humidity_2m": 60.0,
                "precipitation": 0.0,
                "wind_speed_10m": 3.5,
                "weather_code": 1,
            },
            {
                "location_id": "nyc",
                "time": datetime(2026, 11, 10, 10, 15, tzinfo=timezone.utc),
                "fetch_time": datetime(2026, 11, 10, 10, 15, tzinfo=timezone.utc),
                "data_type": "observed",
                "temperature_2m": 18.5,
                "relative_humidity_2m": 55.0,
                "precipitation": 0.2,
                "wind_speed_10m": 4.0,
                "weather_code": 2,
            },
        ])

        feat = build_forecast_features_for_date(status_df, info_df, weather_df, "2026-11-10")
        self.assertEqual(len(feat), 25)

        by_ts = feat.set_index("feature_ts")
        # Chống rò rỉ thời tiết: tại 10:10 chưa được lấy mốc thời tiết 10:15
        self.assertAlmostEqual(float(by_ts.loc[pd.Timestamp("2026-11-10T10:10:00Z"), "temperature_2m"]), 15.0)
        self.assertAlmostEqual(float(by_ts.loc[pd.Timestamp("2026-11-10T10:15:00Z"), "temperature_2m"]), 18.5)
        self.assertAlmostEqual(float(by_ts.loc[pd.Timestamp("2026-11-10T10:20:00Z"), "temperature_2m"]), 18.5)

        # Tại 11:00 (k=12 -> bikes=32): kiểm tra lag và nhãn tương lai 15/30/60p
        r11 = by_ts.loc[pd.Timestamp("2026-11-10T11:00:00Z")]
        self.assertEqual(r11["location_id"], "nyc")
        self.assertAlmostEqual(float(r11["bikes_available"]), 32.0)
        self.assertAlmostEqual(float(r11["lag_5m_bikes"]), 31.0)
        self.assertAlmostEqual(float(r11["lag_15m_bikes"]), 29.0)
        self.assertAlmostEqual(float(r11["lag_30m_bikes"]), 26.0)
        self.assertAlmostEqual(float(r11["lag_60m_bikes"]), 20.0)
        self.assertAlmostEqual(float(r11["delta_15m_bikes"]), 3.0)
        self.assertAlmostEqual(float(r11["delta_30m_bikes"]), 6.0)
        self.assertAlmostEqual(float(r11["label_bikes_15m"]), 35.0)
        self.assertAlmostEqual(float(r11["label_bikes_30m"]), 38.0)
        self.assertAlmostEqual(float(r11["label_bikes_60m"]), 44.0)

        # Kiểm tra ghi Parquet và tính idempotent khi chạy lại
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            for ds_name, df in (("station_status", status_df), ("station_information", info_df), ("weather", weather_df)):
                p_dir = cfg.storage.local_root / cfg.storage.silver_bucket / ds_name / "date=2026-11-10"
                p_dir.mkdir(parents=True, exist_ok=True)
                pq.write_table(pa.Table.from_pandas(df, preserve_index=False), str(p_dir / "data.parquet"))

            res1 = run_forecast_features(cfg, target_date="2026-11-10")
            res2 = run_forecast_features(cfg, target_date="2026-11-10")
            self.assertEqual(res1["feature_rows_written"], 25)
            self.assertEqual(res2["feature_rows_written"], 25)
            out_file = cfg.storage.local_root / cfg.storage.gold_bucket / "forecast_features" / "date=2026-11-10" / "data.parquet"
            self.assertEqual(pq.read_table(str(out_file)).num_rows, 25)

    def test_gold_to_clickhouse_mapping_and_watermark(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            hourly_df = pd.DataFrame([
                {
                    "system_id": "lyft_nyc",
                    "station_id": "st-1",
                    "event_date": "2026-11-10",
                    "hour_utc": 14,
                    "obs_count": 10,
                    "rentals": 7,
                    "returns": 9,
                    "net_flow": 2,
                    "avg_bikes_available": 15.5,
                    "min_bikes_available": 12,
                    "max_bikes_available": 19,
                    "avg_docks_available": 24.5,
                    "capacity": 40.0,
                    "occupancy_rate": 0.3875,
                    "zero_bike_minutes": 3.0,
                    "zero_dock_minutes": 0.0,
                    "ebike_ratio": 0.2,
                    "truck_filter_count": 0,
                },
                {
                    "system_id": "velobixi",
                    "station_id": "st-2",
                    "event_date": "2026-11-10",
                    "hour_utc": 15,
                    "obs_count": 5,
                    "rentals": 2,
                    "returns": 1,
                    "net_flow": -1,
                    "avg_bikes_available": 4.0,
                    "min_bikes_available": 0,
                    "max_bikes_available": 6,
                    "avg_docks_available": 16.0,
                    "capacity": 20.0,
                    "occupancy_rate": 0.2,
                    "zero_bike_minutes": 12.0,
                    "zero_dock_minutes": 0.0,
                    "ebike_ratio": 0.0,
                    "truck_filter_count": 0,
                },
                {
                    "system_id": "veo-nyc",
                    "station_id": "veo-nyc:882a100d63fffff",
                    "event_date": "2026-11-10",
                    "hour_utc": 15,
                    "obs_count": 4,
                    "rentals": 1,
                    "returns": 2,
                    "net_flow": 1,
                    "avg_bikes_available": 10.0,
                    "min_bikes_available": 8,
                    "max_bikes_available": 12,
                    "avg_docks_available": None,
                    "capacity": None,
                    "occupancy_rate": None,
                    "zero_bike_minutes": 0.0,
                    "zero_dock_minutes": 0.0,
                    "ebike_ratio": 1.0,
                    "truck_filter_count": 0,
                    "operator": "veo",
                    "h3_cell": "882a100d63fffff",
                    "is_virtual": True,
                    "avg_low_battery_count": 2.5,
                    "avg_low_battery_ratio": 0.2,
                },
            ])
            h_dir = cfg.storage.local_root / cfg.storage.gold_bucket / "station_hourly" / "date=2026-11-10"
            h_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pandas(hourly_df, preserve_index=False), str(h_dir / "data.parquet"))

            dry = publish_gold_to_clickhouse(cfg, target_date="2026-11-10", dry_run=True)
            self.assertEqual(dry["status"], "DRY_RUN")
            self.assertEqual(dry["flow_rows_prepared"], 3)
            self.assertEqual(dry["watermark_ts"], "2026-11-10T16:00:00+00:00")

            fake_writer = _FakeClickHouseWriter()
            res = publish_gold_to_clickhouse(cfg, target_date="2026-11-10", writer=fake_writer)
            self.assertEqual(res["status"], "OK")
            self.assertEqual(res["flow_rows_written"], 3)
            self.assertEqual(res["watermark_rows_written"], 4)

            expected_flow_cols = {
                "system_id", "station_id", "hour_ts", "bikes_in", "bikes_out",
                "net_flow", "avg_bikes", "min_bikes", "max_bikes",
                "empty_minutes", "full_minutes",
                "operator", "h3_cell", "is_virtual", "low_battery_count", "low_battery_ratio",
                "computed_at",
            }
            written_flow = fake_writer.flow_batches[0]
            self.assertEqual(set(written_flow[0].keys()), expected_flow_cols)
            self.assertEqual(written_flow[0]["bikes_in"], 9)
            self.assertEqual(written_flow[0]["bikes_out"], 7)
            self.assertEqual(written_flow[0]["min_bikes"], 12)
            self.assertEqual(written_flow[0]["max_bikes"], 19)
            self.assertEqual(written_flow[0]["empty_minutes"], 3)
            self.assertEqual(written_flow[0]["operator"], "citibike")
            self.assertIsNone(written_flow[0]["h3_cell"])
            self.assertEqual(written_flow[0]["is_virtual"], 0)
            self.assertEqual(written_flow[0]["low_battery_count"], 0.0)
            self.assertEqual(written_flow[0]["low_battery_ratio"], 0.0)

            self.assertEqual(written_flow[2]["system_id"], "veo-nyc")
            self.assertEqual(written_flow[2]["operator"], "veo")
            self.assertEqual(written_flow[2]["h3_cell"], "882a100d63fffff")
            self.assertEqual(written_flow[2]["is_virtual"], 1)
            self.assertAlmostEqual(written_flow[2]["low_battery_count"], 2.5)
            self.assertAlmostEqual(written_flow[2]["low_battery_ratio"], 0.2)

            wm_table, wm_rows = fake_writer.inserts[0]
            self.assertEqual(wm_table, "batch_watermark")
            by_sys = {r["system_id"]: r for r in wm_rows}
            self.assertEqual(by_sys["lyft_nyc"]["watermark_ts"], datetime(2026, 11, 10, 15, 0, tzinfo=timezone.utc))
            self.assertEqual(by_sys["veo-nyc"]["watermark_ts"], datetime(2026, 11, 10, 16, 0, tzinfo=timezone.utc))
            self.assertEqual(by_sys["velobixi"]["watermark_ts"], datetime(2026, 11, 10, 16, 0, tzinfo=timezone.utc))
            self.assertEqual(by_sys[""]["watermark_ts"], datetime(2026, 11, 10, 16, 0, tzinfo=timezone.utc))
            self.assertEqual(by_sys[""]["rows_processed"], 3)

            fake_writer_no_wm = _FakeClickHouseWriter()
            res_no_wm = publish_gold_to_clickhouse(
                cfg, target_date="2026-11-10", writer=fake_writer_no_wm, update_watermark=False
            )
            self.assertEqual(res_no_wm["flow_rows_written"], 3)
            self.assertEqual(res_no_wm["watermark_rows_written"], 0)
            self.assertIsNone(res_no_wm["watermark_ts"])
            self.assertEqual(fake_writer_no_wm.inserts, [])

    def test_publish_forecast_features_to_clickhouse(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            empty_res = publish_forecast_features_to_clickhouse(cfg, target_date="2026-11-10")
            self.assertEqual(empty_res["status"], "NO_DATA")
            self.assertEqual(empty_res["feature_rows_written"], 0)

            feat_df = pd.DataFrame([{
                "system_id": "lyft_nyc",
                "station_id": "st-1",
                "location_id": "nyc",
                "event_date": "2026-11-10",
                "feature_ts": datetime(2026, 11, 10, 11, 0, tzinfo=timezone.utc),
                "bikes_available": 10.0,
                "docks_available": 5.0,
                "ebikes_available": 2.0,
                "capacity": 15.0,
                "occupancy_rate": 10.0 / 15.0,
                "lag_5m_bikes": 9.0,
                "lag_15m_bikes": 8.0,
                "lag_30m_bikes": 7.0,
                "lag_60m_bikes": None,
                "delta_15m_bikes": 2.0,
                "delta_30m_bikes": 3.0,
                "rolling_mean_30m_bikes": 8.5,
                "hour_utc": 11,
                "minute_utc": 0,
                "day_of_week": 1,
                "is_weekend": 0,
                "sin_hour": 0.258819,
                "cos_hour": -0.965926,
                "temperature_2m": 16.0,
                "relative_humidity_2m": 60.0,
                "precipitation": 0.0,
                "wind_speed_10m": 3.0,
                "weather_code": 1.0,
                "label_bikes_15m": 11.0,
                "label_bikes_30m": 12.0,
                "label_bikes_60m": None,
            }])
            f_dir = cfg.storage.local_root / cfg.storage.gold_bucket / "forecast_features" / "date=2026-11-10"
            f_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pandas(feat_df, preserve_index=False), str(f_dir / "data.parquet"))

            dry = publish_forecast_features_to_clickhouse(cfg, target_date="2026-11-10", dry_run=True)
            self.assertEqual(dry["status"], "DRY_RUN")
            self.assertEqual(dry["feature_rows_prepared"], 1)

            fake_writer = _FakeClickHouseWriter()
            res = publish_forecast_features_to_clickhouse(cfg, target_date="2026-11-10", writer=fake_writer)
            self.assertEqual(res["status"], "OK")
            self.assertEqual(res["feature_rows_written"], 1)
            row = fake_writer.feature_batches[0][0]
            self.assertEqual(set(FEATURE_COLUMNS) | {"computed_at"}, set(row.keys()))
            self.assertIsNone(row["lag_60m_bikes"])
            self.assertIsNone(row["label_bikes_60m"])
            self.assertEqual(row["event_date"].isoformat(), "2026-11-10")


if __name__ == "__main__":
    unittest.main()
