"""Kiểm thử tự động cho Batch Layer (BAT-T2, BAT-T3, BAT-T4)."""
import py_compile
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from batch.bronze_to_silver import process_dataset
from batch.config import ALL_DATASETS, ALL_TOPICS, TOPIC_TO_DATASET, BatchConfig, KafkaConfig, S3Config, StorageLayout
from batch.dags.daily_batch_dag import bronze_partition_exists
from batch.data_quality import generate_daily_report
from batch.kafka_to_bronze import BRONZE_SCHEMA, _extract_record, read_files
from batch.storage import ensure_local_layout
from common.envelope import (
    DlqEnvelope,
    RawEnvelope,
    StationInfoEnvelope,
    StationStatusEnvelope,
    WeatherEnvelope,
)
from common.schemas.station_info import StationInfo
from common.schemas.station_status import StationStatus
from common.schemas.weather import WeatherMessage


def _make_local_cfg(tmp_dir: str) -> BatchConfig:
    cfg = BatchConfig(
        s3=S3Config(),
        storage=StorageLayout(backend="local", local_root=Path(tmp_dir) / "data"),
        kafka=KafkaConfig(),
    )
    ensure_local_layout(cfg)
    return cfg


def _status_envelope(
    station_id: str = "st-1",
    bikes: int = 10,
    docks: int = 10,
    ebikes: int = 2,
    last_reported: datetime | None = None,
    snapshot_ts: datetime | None = None,
    ingest_ts: datetime | None = None,
    fetched_at: datetime | None = None,
) -> StationStatusEnvelope:
    snap = snapshot_ts or datetime(2026, 11, 10, 15, 0, 0, tzinfo=timezone.utc)
    ing = ingest_ts or snap
    fetched = fetched_at or snap
    payload = StationStatus(
        system_id="citi-bike-nyc",
        station_id=station_id,
        snapshot_ts=snap,
        last_reported=last_reported,
        num_bikes_available=bikes,
        num_docks_available=docks,
        num_ebikes_available=ebikes,
        is_installed=True,
        is_renting=True,
        is_returning=True,
        source_version="2.3",
        ingest_ts=ing,
    )
    return StationStatusEnvelope(
        system_id="citi-bike-nyc",
        source_version="2.3",
        source_last_updated=snap,
        source_ttl=60,
        fetched_at=fetched,
        payload=payload,
    )


def _info_envelope(station_id: str, name: str = "Test Station", capacity: int = 40, ts: datetime | None = None) -> StationInfoEnvelope:
    upd = ts or datetime(2026, 11, 10, 15, 0, 0, tzinfo=timezone.utc)
    payload = StationInfo(
        system_id="citi-bike-nyc",
        station_id=station_id,
        name=name,
        lat=40.75,
        lon=-73.98,
        capacity=capacity,
        region_id="71",
        source_version="2.3",
        updated_at=upd,
    )
    return StationInfoEnvelope(
        system_id="citi-bike-nyc",
        source_version="2.3",
        source_last_updated=upd,
        source_ttl=3600,
        fetched_at=upd,
        payload=payload,
    )


def _weather_envelope(loc: str, ts: datetime) -> WeatherEnvelope:
    msg = WeatherMessage(
        location_id=loc,
        latitude=40.71,
        longitude=-74.01,
        time=ts,
        fetch_time=ts,
        data_type="observed",
        interval=900,
        temperature_2m=12.5,
        precipitation=0.0,
        wind_speed_10m=4.2,
    )
    return WeatherEnvelope(
        system_id=f"open-meteo:{loc}",
        source_ttl=900,
        fetched_at=ts,
        payload=msg,
    )


def _write_bronze_envelopes(cfg: BatchConfig, dataset: str, envs: list, part_dt: datetime) -> None:
    part_dir = (
        cfg.storage.local_root
        / cfg.storage.bronze_bucket
        / dataset
        / f"year={part_dt.year:04d}"
        / f"month={part_dt.month:02d}"
        / f"day={part_dt.day:02d}"
        / f"hour={part_dt.hour:02d}"
    )
    part_dir.mkdir(parents=True, exist_ok=True)
    rows = []
    for env in envs:
        raw = env.model_dump_json()
        _, extracted = _extract_record(raw, key=env.key())
        extracted.pop("part", None)
        rows.append(extracted)
    pq.write_table(pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA), str(part_dir / "part-test.parquet"))


class BatchPipelineTests(unittest.TestCase):
    def test_vehicle_status_is_configured_for_bronze(self) -> None:
        self.assertEqual(TOPIC_TO_DATASET["vehicle.status"], "vehicle_status")
        self.assertIn("vehicle.status", ALL_TOPICS)
        self.assertIn("vehicle_status", ALL_DATASETS)

    def test_kafka_to_bronze_skips_dlq_files_and_records(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            out_dir = Path(tmp) / "out"
            out_dir.mkdir()

            st_env = _status_envelope("st-1", last_reported=datetime(2026, 11, 10, 15, 0, tzinfo=timezone.utc))
            dlq_env = DlqEnvelope.build(
                original_data={"bad": 1},
                original_topic="gbfs.station_status",
                original_record_type="station_status",
                system_id="citi-bike-nyc",
                error=ValueError("invalid"),
            )

            (out_dir / "ingestion.dlq.citi-bike-nyc.jsonl").write_text(dlq_env.model_dump_json() + "\n", encoding="utf-8")
            (out_dir / "gbfs.station_status.citi-bike-nyc.jsonl").write_text(
                st_env.model_dump_json() + "\n" + dlq_env.model_dump_json() + "\n",
                encoding="utf-8",
            )

            stats = read_files(cfg, [str(out_dir / "*.jsonl")])
            self.assertEqual(stats.get("station_status"), 1)
            self.assertNotIn("dlq", stats)

    def test_bronze_to_silver_and_data_quality_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            ts = datetime(2026, 11, 10, 15, 0, tzinfo=timezone.utc)
            snap_stale = ts + timedelta(minutes=10)

            st1_old = _status_envelope("st-1", bikes=5, docks=35, last_reported=ts, snapshot_ts=snap_stale, ingest_ts=ts)
            st1_new = _status_envelope("st-1", bikes=6, docks=34, last_reported=ts, snapshot_ts=snap_stale, ingest_ts=ts + timedelta(seconds=5))
            st2_null = _status_envelope("st-2", bikes=0, docks=0, last_reported=None, snapshot_ts=ts)
            _write_bronze_envelopes(cfg, "station_status", [st1_old, st1_new, st2_null], ts)

            _write_bronze_envelopes(cfg, "station_information", [_info_envelope("st-1"), _info_envelope("st-2")], ts)

            _write_bronze_envelopes(
                cfg,
                "weather",
                [_weather_envelope("nyc", ts), _weather_envelope("nyc", ts + timedelta(minutes=15))],
                ts,
            )

            st_stats = process_dataset(cfg, "station_status", target_date=None)
            process_dataset(cfg, "station_information", target_date="2026-11-10")
            process_dataset(cfg, "weather", target_date="2026-11-10")

            q_file = cfg.storage.local_root / cfg.storage.silver_bucket / "quarantine" / "station_status" / "date=2026-11-10" / "quarantine.parquet"
            self.assertTrue(q_file.is_file())

            self.assertEqual(st_stats["bronze_rows"], 3)
            self.assertEqual(st_stats["valid_rows"], 2)
            self.assertEqual(st_stats["quarantined_rows"], 1)
            self.assertEqual(st_stats["duplicates_removed"], 1)
            self.assertEqual(st_stats["silver_rows_written"], 1)

            report = generate_daily_report(cfg, "2026-11-10")
            self.assertEqual(report["overall_status"], "WARN")
            dq_st = report["datasets"]["station_status"]
            self.assertEqual(dq_st["bronze_rows"], 3)
            self.assertEqual(dq_st["schema_valid_rows"], 2)
            self.assertEqual(dq_st["quarantine_rows"], 1)
            self.assertEqual(dq_st["duplicate_count"], 1)
            self.assertEqual(dq_st["silver_rows"], 1)
            self.assertAlmostEqual(dq_st["schema_valid_rate"], 0.6667, places=4)

            sg = report["station_gaps"]
            self.assertEqual(sg["expected_stations"], 2)
            self.assertEqual(sg["reporting_stations"], 1)
            self.assertEqual(sg["missing_stations_count"], 1)
            self.assertAlmostEqual(sg["station_coverage_rate"], 0.5, places=4)
            self.assertEqual(sg["observed_hours_utc"], [15])
            self.assertEqual(len(sg["missing_hours_utc"]), 23)
            self.assertEqual(sg["stale_stations_count"], 1)

            wg_nyc = report["weather_gaps"]["nyc"]
            self.assertEqual(wg_nyc["distinct_slots"], 2)
            self.assertEqual(wg_nyc["missing_slots"], 94)

            dq_dir = cfg.storage.local_root / cfg.storage.gold_bucket / "dq_reports" / "date=2026-11-10"
            self.assertTrue((dq_dir / "report.json").is_file())
            self.assertTrue((dq_dir / "summary.parquet").is_file())

    def test_airflow_dag_compiles_and_sensor_callable(self) -> None:
        dag_path = Path(__file__).resolve().parents[1] / "dags" / "daily_batch_dag.py"
        py_compile.compile(str(dag_path), doraise=True)

        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            self.assertFalse(bronze_partition_exists("2026-11-10", cfg=cfg))

            ts = datetime(2026, 11, 10, 15, 0, tzinfo=timezone.utc)
            _write_bronze_envelopes(cfg, "station_status", [_status_envelope("st-1", last_reported=ts)], ts)
            self.assertTrue(bronze_partition_exists("2026-11-10", cfg=cfg))

    def test_new_topics_skip_raw_and_corrupt_bronze_parquet(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            out_dir = Path(tmp) / "out"
            out_dir.mkdir()
            ts = datetime(2026, 11, 10, 15, 0, tzinfo=timezone.utc)

            st_env = _status_envelope("st-1", last_reported=ts)
            raw_env = RawEnvelope.build(
                system_id="lyft_nyc",
                source_kind="gbfs",
                feed_name="station_status",
                body={"data": {}},
                url="https://example.test",
                http_status=200,
                body_sha256="abc",
                body_bytes=12,
            )
            (out_dir / "station.status.lyft_nyc.jsonl").write_text(st_env.model_dump_json() + "\n", encoding="utf-8")
            (out_dir / "raw.http_response.lyft_nyc.jsonl").write_text(raw_env.model_dump_json() + "\n", encoding="utf-8")
            (out_dir / "vehicle.status.lyft_nyc.jsonl").write_text(
                '{"schema_version":"1.0","record_type":"free_bike_status","system_id":"lyft_nyc","payload":{"bike_id":"b1"}}\n',
                encoding="utf-8",
            )

            stats = read_files(cfg, [str(out_dir / "*.jsonl")])
            self.assertEqual(stats.get("station_status"), 1)
            self.assertEqual(stats.get("vehicle_status"), 1)
            self.assertEqual(set(stats), {"station_status", "vehicle_status"})

            vehicle_files = list((cfg.storage.local_root / cfg.storage.bronze_bucket / "vehicle_status").rglob("*.parquet"))
            self.assertEqual(len(vehicle_files), 1)
            vehicle_table = pq.read_table(vehicle_files[0])
            self.assertEqual(vehicle_table.num_rows, 1)
            self.assertEqual(vehicle_table.column("topic")[0].as_py(), "vehicle.status")
            self.assertEqual(vehicle_table.column("record_type")[0].as_py(), "free_bike_status")
            self.assertIn('"bike_id":"b1"', vehicle_table.column("raw_envelope")[0].as_py())

            corrupt_dir = cfg.storage.local_root / cfg.storage.bronze_bucket / "station_status" / "year=2026" / "month=11" / "day=10" / "hour=15"
            corrupt_dir.mkdir(parents=True, exist_ok=True)
            (corrupt_dir / "corrupt-empty.parquet").write_bytes(b"BAD")

            silver_stats = process_dataset(cfg, "station_status", target_date="2026-11-10")
            self.assertEqual(len(silver_stats["corrupt_files"]), 1)
            self.assertEqual(silver_stats["silver_rows_written"], 1)

    def test_bronze_to_silver_chunked_streaming_and_date_pruning(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = _make_local_cfg(tmp)
            t10 = datetime(2026, 11, 10, 10, 0, tzinfo=timezone.utc)
            t08 = datetime(2026, 11, 8, 10, 0, tzinfo=timezone.utc)

            # Ngày cũ 2026-11-08 (phải được bỏ qua khi target_date="2026-11-10")
            _write_bronze_envelopes(cfg, "station_status", [_status_envelope("st-old", last_reported=t08, snapshot_ts=t08)], t08)

            # Ngày 2026-11-10 chia thành nhiều bản ghi có trùng lặp và 1 dòng lỗi
            envs = [
                _status_envelope("st-1", bikes=1, last_reported=t10, snapshot_ts=t10, ingest_ts=t10),
                _status_envelope("st-1", bikes=9, last_reported=t10, snapshot_ts=t10, ingest_ts=t10 + timedelta(seconds=10)),
                _status_envelope("st-2", bikes=3, last_reported=t10, snapshot_ts=t10),
                _status_envelope("st-3", bikes=4, last_reported=t10 + timedelta(minutes=5), snapshot_ts=t10 + timedelta(minutes=5)),
                _status_envelope("st-bad", bikes=0, last_reported=None, snapshot_ts=t10),
            ]
            _write_bronze_envelopes(cfg, "station_status", envs[:3], t10)
            _write_bronze_envelopes(cfg, "station_status", envs[3:], t10 + timedelta(hours=1))

            stats = process_dataset(cfg, "station_status", target_date="2026-11-10", chunk_size=2)
            self.assertEqual(stats["bronze_rows"], 5)
            self.assertEqual(stats["valid_rows"], 4)
            self.assertEqual(stats["quarantined_rows"], 1)
            self.assertEqual(stats["duplicates_removed"], 1)
            self.assertEqual(stats["silver_rows_written"], 3)

            out_file = cfg.storage.local_root / cfg.storage.silver_bucket / "station_status" / "date=2026-11-10" / "data.parquet"
            df = pq.read_table(str(out_file)).to_pandas()
            st1 = df[df["station_id"] == "st-1"].iloc[0]
            self.assertEqual(int(st1["num_bikes_available"]), 9)
            self.assertFalse((cfg.storage.local_root / cfg.storage.silver_bucket / "station_status" / "date=2026-11-08").exists())


if __name__ == "__main__":
    unittest.main()
