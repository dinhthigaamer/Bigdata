"""Kiểm thử tự động cho BAT-T7 (gộp file nhỏ Bronze và chạy lại toàn bộ DAG idempotent)."""
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from batch.bench_batch import _generate_synthetic_bronze, _run_day_dag, _snapshot_day
from batch.config import BatchConfig, KafkaConfig, S3Config, StorageLayout
from batch.kafka_to_bronze import BRONZE_SCHEMA
from batch.storage import compact_bronze_day, ensure_local_layout, list_parquet_files, resolve_pyarrow_fs_and_path


def _make_local_cfg(tmp_dir: str) -> BatchConfig:
    cfg = BatchConfig(
        s3=S3Config(),
        storage=StorageLayout(backend="local", local_root=Path(tmp_dir) / "data"),
        kafka=KafkaConfig(),
    )
    ensure_local_layout(cfg)
    return cfg


class BatT7Tests(unittest.TestCase):
    def test_compact_bronze_day_reduces_small_files_without_row_loss(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            ts = datetime(2026, 11, 10, 10, 0, tzinfo=timezone.utc)
            h_dir = cfg.storage.local_root / cfg.storage.bronze_bucket / "station_status" / "year=2026/month=11/day=10/hour=10"
            h_dir.mkdir(parents=True, exist_ok=True)

            for i in range(6):
                row = {
                    "topic": "station.status",
                    "message_key": f"lyft_nyc:st-{i}",
                    "raw_envelope": json.dumps({"schema_version": "1.0", "record_type": "station_status", "idx": i}),
                    "schema_version": "1.0",
                    "record_type": "station_status",
                    "system_id": "lyft_nyc",
                    "fetched_at": ts.isoformat(),
                    "bronze_ingest_ts": ts,
                }
                pq.write_table(pa.Table.from_pylist([row], schema=BRONZE_SCHEMA), str(h_dir / f"part-{i:02d}.parquet"))

            c1 = compact_bronze_day(cfg, "station_status", "2026-11-10")
            self.assertEqual(c1["files_before"], 6)
            self.assertEqual(c1["files_after"], 1)
            self.assertEqual(c1["hours_compacted"], 1)
            self.assertEqual(c1["rows_total"], 6)

            c2 = compact_bronze_day(cfg, "station_status", "2026-11-10")
            self.assertEqual(c2["hours_compacted"], 0)
            self.assertEqual(c2["files_before"], 1)
            self.assertEqual(c2["files_after"], 1)
            self.assertEqual(c2["rows_total"], 6)

    def test_full_dag_rerun_is_strictly_idempotent_and_cleans_stale_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            dates = ["2026-11-09", "2026-11-10"]
            _generate_synthetic_bronze(cfg, dates, stations=10, interval_min=15, files_per_hour=2)

            # Chạy ngày 2026-11-09 trước để có dữ liệu nối qua 00:00 UTC
            _run_day_dag(cfg, "2026-11-09")

            # Cắm 1 file cũ thừa trong phân vùng Silver 2026-11-10
            stale_dir = cfg.storage.local_root / cfg.storage.silver_bucket / "station_status" / "date=2026-11-10"
            stale_dir.mkdir(parents=True, exist_ok=True)
            stale_file = stale_dir / "part-stale.parquet"
            stale_file.write_bytes(b"stale")

            _run_day_dag(cfg, "2026-11-10")
            self.assertFalse(stale_file.exists())
            s_fs, s_root = resolve_pyarrow_fs_and_path(cfg, "silver", "station_status", "date=2026-11-10")
            self.assertEqual(len(list_parquet_files(s_fs, s_root)), 1)

            snap1 = _snapshot_day(cfg, "2026-11-10")
            _run_day_dag(cfg, "2026-11-10")
            snap2 = _snapshot_day(cfg, "2026-11-10")

            self.assertEqual(snap1, snap2)
            for key in (
                "silver_station_status",
                "silver_station_information",
                "silver_weather",
                "gold_station_hourly",
                "gold_station_profile_24h",
                "gold_forecast_features",
            ):
                self.assertEqual(snap2[key]["files"], 1)
                self.assertEqual(snap2[key]["duplicates"], 0)
            self.assertGreater(snap2["gold_station_hourly"]["rows"], 0)
            self.assertGreater(snap2["gold_forecast_features"]["rows"], 0)


if __name__ == "__main__":
    unittest.main()
