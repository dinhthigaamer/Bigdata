"""Kiểm thử riêng cho BAT-T5 (`silver_to_gold`), giữ tách khỏi commit BAT-T1..T4."""
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from batch.config import BatchConfig, KafkaConfig, S3Config, StorageLayout, TRUCK_DELTA_THRESHOLD
from batch.silver_to_gold import (
    HOUR_COL_NAMES,
    compute_station_hourly,
    compute_station_profile_24h,
    run_silver_to_gold,
)
from batch.storage import ensure_local_layout
from pathlib import Path


def _make_local_cfg(tmp_dir: str) -> BatchConfig:
    cfg = BatchConfig(
        s3=S3Config(),
        storage=StorageLayout(backend="local", local_root=Path(tmp_dir) / "data"),
        kafka=KafkaConfig(),
    )
    ensure_local_layout(cfg)
    return cfg


class SilverToGoldTests(unittest.TestCase):
    def test_silver_to_gold_24h_metrics_and_truck_filter(self) -> None:
        base = datetime(2026, 11, 10, 0, 0, tzinfo=timezone.utc)
        rows = []

        def add_obs(h: int, m: int, bikes: int, docks: int, ebikes: int = 0) -> None:
            ts = base + timedelta(hours=h, minutes=m)
            rows.append({
                "system_id": "citi-bike-nyc",
                "station_id": "st-A",
                "last_reported": ts,
                "snapshot_ts": ts,
                "event_date": "2026-11-10",
                "num_bikes_available": bikes,
                "num_bikes_disabled": 0,
                "num_docks_available": docks,
                "num_docks_disabled": 0,
                "num_ebikes_available": ebikes,
                "is_installed": True,
            })

        self.assertEqual(TRUCK_DELTA_THRESHOLD, 8)

        add_obs(0, 0, bikes=20, docks=20, ebikes=8)
        add_obs(0, 1, bikes=16, docks=24, ebikes=8)
        add_obs(0, 2, bikes=19, docks=21, ebikes=8)

        # +9 và -10 (> 8) phải bị lọc xe tải
        add_obs(1, 0, bikes=19, docks=21, ebikes=5)
        add_obs(1, 5, bikes=28, docks=12, ebikes=5)
        add_obs(2, 0, bikes=28, docks=12, ebikes=5)
        add_obs(2, 5, bikes=18, docks=22, ebikes=5)

        add_obs(3, 0, bikes=0, docks=40, ebikes=0)
        add_obs(3, 5, bikes=0, docks=40, ebikes=0)
        add_obs(4, 0, bikes=40, docks=0, ebikes=10)
        add_obs(4, 5, bikes=40, docks=0, ebikes=10)

        # +8 đúng bằng ngưỡng -> không bị lọc
        add_obs(5, 0, bikes=10, docks=30, ebikes=5)
        add_obs(5, 5, bikes=18, docks=22, ebikes=5)

        for h in range(6, 24):
            add_obs(h, 0, bikes=10, docks=30, ebikes=5)

        status_df = pd.DataFrame(rows)
        info_df = pd.DataFrame([{
            "system_id": "citi-bike-nyc",
            "station_id": "st-A",
            "name": "Station A",
            "region_id": "71",
            "capacity": 40,
            "updated_at": base,
        }])

        hourly = compute_station_hourly(status_df, info_df)
        self.assertEqual(len(hourly), 24)

        by_hr = hourly.set_index("hour_utc")
        self.assertEqual(int(by_hr.loc[0, "rentals"]), 4)
        self.assertEqual(int(by_hr.loc[0, "returns"]), 3)
        self.assertEqual(int(by_hr.loc[0, "net_flow"]), -1)
        self.assertEqual(int(by_hr.loc[0, "min_bikes_available"]), 16)
        self.assertEqual(int(by_hr.loc[0, "max_bikes_available"]), 20)
        self.assertEqual(int(by_hr.loc[0, "truck_filter_count"]), 0)

        expected_ebike_h0 = (8 / 20 + 8 / 16 + 8 / 19) / 3
        self.assertAlmostEqual(float(by_hr.loc[0, "ebike_ratio"]), expected_ebike_h0, places=5)

        self.assertEqual(int(by_hr.loc[1, "truck_filter_count"]), 1)
        self.assertEqual(int(by_hr.loc[1, "returns"]), 0)
        self.assertEqual(int(by_hr.loc[2, "truck_filter_count"]), 1)
        self.assertEqual(int(by_hr.loc[2, "rentals"]), 0)

        self.assertAlmostEqual(float(by_hr.loc[3, "zero_bike_minutes"]), 6.0, places=4)
        self.assertAlmostEqual(float(by_hr.loc[3, "occupancy_rate"]), 0.0, places=4)
        self.assertEqual(int(by_hr.loc[3, "min_bikes_available"]), 0)
        self.assertAlmostEqual(float(by_hr.loc[4, "zero_dock_minutes"]), 6.0, places=4)
        self.assertAlmostEqual(float(by_hr.loc[4, "occupancy_rate"]), 1.0, places=4)
        self.assertEqual(int(by_hr.loc[4, "max_bikes_available"]), 40)
        self.assertEqual(int(by_hr.loc[5, "returns"]), 8)
        self.assertEqual(int(by_hr.loc[5, "truck_filter_count"]), 0)

        profile = compute_station_profile_24h(hourly, info_df)
        self.assertEqual(len(profile), 1)
        row = profile.iloc[0]
        self.assertEqual(int(row["observed_hours"]), 24)
        self.assertEqual(int(row["total_rentals"]), 4)
        self.assertEqual(int(row["total_returns"]), 11)
        self.assertEqual(int(row["total_truck_filter_count"]), 2)
        self.assertAlmostEqual(float(row["total_zero_bike_minutes"]), 6.0, places=4)
        self.assertAlmostEqual(float(row["total_zero_dock_minutes"]), 6.0, places=4)
        self.assertEqual(row["name"], "Station A")
        for col in HOUR_COL_NAMES:
            self.assertFalse(pd.isna(row[col]))

        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            s_dir = cfg.storage.local_root / cfg.storage.silver_bucket / "station_status" / "date=2026-11-10"
            i_dir = cfg.storage.local_root / cfg.storage.silver_bucket / "station_information" / "date=2026-11-10"
            s_dir.mkdir(parents=True, exist_ok=True)
            i_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pandas(status_df, preserve_index=False), str(s_dir / "data.parquet"))
            pq.write_table(pa.Table.from_pandas(info_df, preserve_index=False), str(i_dir / "data.parquet"))

            gold_stats = run_silver_to_gold(cfg, target_date="2026-11-10")
            self.assertEqual(gold_stats["hourly_rows_written"], 24)
            self.assertEqual(gold_stats["profile_stations_written"], 1)

    def test_cross_midnight_delta_continuity(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            day1_ts = datetime(2026, 11, 9, 23, 55, tzinfo=timezone.utc)
            day2_ts = datetime(2026, 11, 10, 0, 0, tzinfo=timezone.utc)
            base_row = {
                "system_id": "lyft_nyc",
                "station_id": "st-cross",
                "num_bikes_disabled": 0,
                "num_docks_disabled": 0,
                "num_ebikes_available": 1,
                "is_installed": True,
            }
            df_d1 = pd.DataFrame([{
                **base_row,
                "last_reported": day1_ts,
                "snapshot_ts": day1_ts,
                "event_date": "2026-11-09",
                "num_bikes_available": 15,
                "num_docks_available": 25,
            }])
            df_d2 = pd.DataFrame([{
                **base_row,
                "last_reported": day2_ts,
                "snapshot_ts": day2_ts,
                "event_date": "2026-11-10",
                "num_bikes_available": 12,
                "num_docks_available": 28,
            }])
            for d, df in (("2026-11-09", df_d1), ("2026-11-10", df_d2)):
                s_dir = cfg.storage.local_root / cfg.storage.silver_bucket / "station_status" / f"date={d}"
                s_dir.mkdir(parents=True, exist_ok=True)
                pq.write_table(pa.Table.from_pandas(df, preserve_index=False), str(s_dir / "data.parquet"))

            run_silver_to_gold(cfg, target_date="2026-11-10")
            out_path = cfg.storage.local_root / cfg.storage.gold_bucket / "station_hourly" / "date=2026-11-10" / "data.parquet"
            out_df = pq.read_table(str(out_path)).to_pandas()
            self.assertEqual(len(out_df), 1)
            self.assertEqual(int(out_df.iloc[0]["rentals"]), 3)
            self.assertEqual(int(out_df.iloc[0]["min_bikes_available"]), 12)
            self.assertEqual(int(out_df.iloc[0]["max_bikes_available"]), 12)

    def test_virtual_station_nullable_docks_and_low_battery(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            ts = datetime(2026, 12, 23, 10, 0, tzinfo=timezone.utc)
            status_df = pd.DataFrame([{
                "system_id": "veo-nyc",
                "station_id": "veo-nyc:882a100d63fffff",
                "operator": "veo",
                "h3_cell": "882a100d63fffff",
                "is_virtual": True,
                "last_reported": ts,
                "snapshot_ts": ts,
                "event_date": "2026-12-23",
                "num_bikes_available": 0,
                "num_bikes_disabled": 0,
                "num_docks_available": None,
                "num_docks_disabled": 0,
                "num_ebikes_available": 0,
                "low_battery_count": 3,
                "low_battery_ratio": 0.25,
                "is_installed": True,
            }])
            s_dir = cfg.storage.local_root / cfg.storage.silver_bucket / "station_status" / "date=2026-12-23"
            s_dir.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pandas(status_df, preserve_index=False), str(s_dir / "data.parquet"))

            stats = run_silver_to_gold(cfg, target_date="2026-12-23", skip_profile=True)
            self.assertEqual(stats["hourly_rows_written"], 1)
            self.assertEqual(stats["profile_stations_written"], 0)
            self.assertFalse(
                (cfg.storage.local_root / cfg.storage.gold_bucket / "station_profile_24h" / "data.parquet").exists()
            )

            out_path = cfg.storage.local_root / cfg.storage.gold_bucket / "station_hourly" / "date=2026-12-23" / "data.parquet"
            out_df = pq.read_table(str(out_path)).to_pandas()
            self.assertEqual(len(out_df), 1)
            row = out_df.iloc[0]
            self.assertAlmostEqual(float(row["zero_dock_minutes"]), 0.0, places=4)
            self.assertTrue(pd.isna(row["avg_docks_available"]))
            self.assertTrue(pd.isna(row["occupancy_rate"]))
            self.assertAlmostEqual(float(row["avg_low_battery_count"]), 3.0, places=4)
            self.assertAlmostEqual(float(row["avg_low_battery_ratio"]), 0.25, places=4)
            self.assertEqual(int(row["empty_cell_flag"]), 1)
            self.assertEqual(row["operator"], "veo")
            self.assertTrue(bool(row["is_virtual"]))


if __name__ == "__main__":
    unittest.main()
