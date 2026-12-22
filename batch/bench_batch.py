"""BAT-T7: Đo thời gian chạy DAG tích lũy, tối ưu file/partition Bronze và kiểm chứng idempotent."""
import argparse
import gc
import json
import os
import platform
import tempfile
import time
import tracemalloc
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from batch.bronze_to_silver import process_dataset
from batch.config import (
    ALL_DATASETS,
    BatchConfig,
    KafkaConfig,
    S3Config,
    StorageLayout,
    load_config,
)
from batch.data_quality import generate_daily_report
from batch.forecast_features import run_forecast_features
from batch.gold_to_clickhouse import publish_gold_to_clickhouse
from batch.kafka_to_bronze import BRONZE_SCHEMA
from batch.silver_to_gold import run_silver_to_gold
from batch.storage import (
    compact_bronze_day,
    ensure_local_layout,
    list_date_partitions,
    list_parquet_files,
    read_parquet_dir,
    resolve_pyarrow_fs_and_path,
)


def _dir_file_stats(fs: pafs.FileSystem, root: str) -> tuple[int, float]:
    files = list_parquet_files(fs, root)
    total_bytes = 0
    for f in files:
        try:
            info = fs.get_file_info(f)
            if info.size is not None:
                total_bytes += int(info.size)
        except Exception:
            pass
    return len(files), total_bytes / (1024 * 1024)


def _generate_synthetic_bronze(
    cfg: BatchConfig,
    dates: List[str],
    stations: int,
    interval_min: int,
    files_per_hour: int,
) -> Dict[str, int]:
    """Sinh dữ liệu Bronze giả lập nhiều ngày, chia nhỏ nhiều file/giờ để đo compaction."""
    status_rows_total = 0
    info_rows_total = 0
    weather_rows_total = 0

    for d_idx, date_str in enumerate(dates):
        day_start = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)

        # station_information (1 snapshot/ngày)
        info_dir = (
            cfg.storage.local_root
            / cfg.storage.bronze_bucket
            / "station_information"
            / f"year={day_start.year:04d}/month={day_start.month:02d}/day={day_start.day:02d}/hour=00"
        )
        info_dir.mkdir(parents=True, exist_ok=True)
        info_items = []
        for s in range(stations):
            st_id = f"st-{s:04d}"
            raw = json.dumps({
                "schema_version": "1.0",
                "record_type": "station_information",
                "system_id": "lyft_nyc",
                "source_version": "2.3",
                "source_last_updated": day_start.isoformat(),
                "source_ttl": 3600,
                "fetched_at": day_start.isoformat(),
                "payload": {
                    "system_id": "lyft_nyc",
                    "station_id": st_id,
                    "name": f"Station {s:04d}",
                    "lat": 40.70 + (s % 100) * 0.001,
                    "lon": -74.00 + (s // 100) * 0.001,
                    "capacity": 30 + (s % 20),
                    "region_id": str(s % 5),
                    "is_charging": (s % 4 == 0),
                    "source_version": "2.3",
                    "updated_at": day_start.isoformat(),
                },
            })
            info_items.append({
                "topic": "station.info",
                "message_key": f"lyft_nyc:{st_id}",
                "raw_envelope": raw,
                "schema_version": "1.0",
                "record_type": "station_information",
                "system_id": "lyft_nyc",
                "fetched_at": day_start.isoformat(),
                "bronze_ingest_ts": day_start,
            })
        pq.write_table(
            pa.Table.from_pylist(info_items, schema=BRONZE_SCHEMA),
            str(info_dir / "part-info-00.parquet"),
            compression="snappy",
        )
        info_rows_total += len(info_items)

        # weather (96 mốc 15 phút/ngày cho nyc)
        w_dir = (
            cfg.storage.local_root
            / cfg.storage.bronze_bucket
            / "weather"
            / f"year={day_start.year:04d}/month={day_start.month:02d}/day={day_start.day:02d}/hour=00"
        )
        w_dir.mkdir(parents=True, exist_ok=True)
        w_items = []
        for slot in range(96):
            wt = day_start + timedelta(minutes=15 * slot)
            raw = json.dumps({
                "schema_version": "1.0",
                "record_type": "weather_message",
                "system_id": "open-meteo:nyc",
                "source_ttl": 900,
                "fetched_at": wt.isoformat(),
                "payload": {
                    "location_id": "nyc",
                    "latitude": 40.71,
                    "longitude": -74.01,
                    "time": wt.isoformat(),
                    "fetch_time": wt.isoformat(),
                    "data_type": "observed",
                    "source": "open_meteo",
                    "interval": 900,
                    "temperature_2m": 12.0 + (slot % 24) * 0.25,
                    "relative_humidity_2m": 60,
                    "precipitation": 0.0,
                    "wind_speed_10m": 3.5,
                    "weather_code": 1,
                },
            })
            w_items.append({
                "topic": "weather",
                "message_key": f"nyc:{wt.strftime('%Y%m%dT%H%M')}",
                "raw_envelope": raw,
                "schema_version": "1.0",
                "record_type": "weather_message",
                "system_id": "open-meteo:nyc",
                "fetched_at": wt.isoformat(),
                "bronze_ingest_ts": wt,
            })
        pq.write_table(
            pa.Table.from_pylist(w_items, schema=BRONZE_SCHEMA),
            str(w_dir / "part-weather-00.parquet"),
            compression="snappy",
        )
        weather_rows_total += len(w_items)

        # station_status: chia theo giờ và tách thành `files_per_hour` file nhỏ
        slots_per_hour = max(1, 60 // interval_min)
        for hour in range(24):
            h_dir = (
                cfg.storage.local_root
                / cfg.storage.bronze_bucket
                / "station_status"
                / f"year={day_start.year:04d}/month={day_start.month:02d}/day={day_start.day:02d}/hour={hour:02d}"
            )
            h_dir.mkdir(parents=True, exist_ok=True)
            h_items = []
            for slot in range(slots_per_hour):
                ts = day_start + timedelta(hours=hour, minutes=slot * interval_min)
                for s in range(stations):
                    row_seq = (d_idx * 24 + hour) * slots_per_hour * stations + slot * stations + s
                    st_id = f"st-{s:04d}"
                    is_dup = (row_seq % 33 == 0 and slot > 0)
                    is_bad = (row_seq % 200 == 0)
                    lr = ts - timedelta(minutes=interval_min) if is_dup else ts
                    cap = 30 + (s % 20)
                    bikes = (s + slot + hour + d_idx) % (cap + 1)
                    raw = json.dumps({
                        "schema_version": "1.0",
                        "record_type": "station_status",
                        "system_id": "lyft_nyc",
                        "source_version": "2.3",
                        "source_last_updated": ts.isoformat(),
                        "source_ttl": 60,
                        "fetched_at": ts.isoformat(),
                        "payload": {
                            "system_id": "lyft_nyc",
                            "station_id": st_id,
                            "snapshot_ts": ts.isoformat(),
                            "last_reported": None if is_bad else lr.isoformat(),
                            "num_bikes_available": bikes,
                            "num_bikes_disabled": 0,
                            "num_docks_available": cap - bikes,
                            "num_docks_disabled": 0,
                            "num_ebikes_available": bikes // 3,
                            "is_installed": True,
                            "is_renting": True,
                            "is_returning": True,
                            "source_version": "2.3",
                            "ingest_ts": ts.isoformat(),
                        },
                    })
                    h_items.append({
                        "topic": "station.status",
                        "message_key": f"lyft_nyc:{st_id}",
                        "raw_envelope": raw,
                        "schema_version": "1.0",
                        "record_type": "station_status",
                        "system_id": "lyft_nyc",
                        "fetched_at": ts.isoformat(),
                        "bronze_ingest_ts": ts,
                    })
            chunks = max(1, min(files_per_hour, len(h_items)))
            step = (len(h_items) + chunks - 1) // chunks
            for fi in range(chunks):
                slice_rows = h_items[fi * step : (fi + 1) * step]
                if slice_rows:
                    pq.write_table(
                        pa.Table.from_pylist(slice_rows, schema=BRONZE_SCHEMA),
                        str(h_dir / f"part-{hour:02d}-{fi:02d}.parquet"),
                        compression="snappy",
                    )
            status_rows_total += len(h_items)

    return {
        "station_status": status_rows_total,
        "station_information": info_rows_total,
        "weather": weather_rows_total,
    }


def _snapshot_day(cfg: BatchConfig, target_date: str) -> dict:
    """Chụp trạng thái số dòng, số file, số khóa trùng và chỉ số tổng hợp của 1 ngày."""
    snap: dict = {"date": target_date}

    for ds, pk_cols in (
        ("station_status", ["system_id", "station_id", "last_reported"]),
        ("station_information", ["system_id", "station_id", "event_date"]),
        ("weather", ["location_id", "time"]),
    ):
        fs, root = resolve_pyarrow_fs_and_path(cfg, "silver", ds, f"date={target_date}")
        df = read_parquet_dir(fs, root)
        fcount, _ = _dir_file_stats(fs, root)
        dups = int(df.duplicated(subset=pk_cols).sum()) if not df.empty else 0
        snap[f"silver_{ds}"] = {"rows": int(len(df)), "files": fcount, "duplicates": dups}

    h_fs, h_root = resolve_pyarrow_fs_and_path(cfg, "gold", "station_hourly", f"date={target_date}")
    h_df = read_parquet_dir(h_fs, h_root)
    h_files, _ = _dir_file_stats(h_fs, h_root)
    snap["gold_station_hourly"] = {
        "rows": int(len(h_df)),
        "files": h_files,
        "duplicates": int(h_df.duplicated(subset=["system_id", "station_id", "event_date", "hour_utc"]).sum()) if not h_df.empty else 0,
        "sum_rentals": int(h_df["rentals"].sum()) if not h_df.empty else 0,
        "sum_returns": int(h_df["returns"].sum()) if not h_df.empty else 0,
        "sum_net_flow": int(h_df["net_flow"].sum()) if not h_df.empty else 0,
    }

    p_fs, p_root = resolve_pyarrow_fs_and_path(cfg, "gold", "station_profile_24h")
    p_df = read_parquet_dir(p_fs, p_root)
    p_files, _ = _dir_file_stats(p_fs, p_root)
    snap["gold_station_profile_24h"] = {
        "rows": int(len(p_df)),
        "files": p_files,
        "duplicates": int(p_df.duplicated(subset=["system_id", "station_id"]).sum()) if not p_df.empty else 0,
    }

    f_fs, f_root = resolve_pyarrow_fs_and_path(cfg, "gold", "forecast_features", f"date={target_date}")
    f_df = read_parquet_dir(f_fs, f_root)
    f_files, _ = _dir_file_stats(f_fs, f_root)
    snap["gold_forecast_features"] = {
        "rows": int(len(f_df)),
        "files": f_files,
        "duplicates": int(f_df.duplicated(subset=["system_id", "station_id", "feature_ts"]).sum()) if not f_df.empty else 0,
    }

    ch_dry = publish_gold_to_clickhouse(cfg, target_date=target_date, dry_run=True)
    snap["gold_to_clickhouse"] = {
        "flow_rows_prepared": ch_dry["flow_rows_prepared"],
        "watermark_ts": ch_dry["watermark_ts"],
    }
    return snap


def _run_day_dag(cfg: BatchConfig, target_date: str) -> None:
    for ds in ALL_DATASETS:
        process_dataset(cfg, ds, target_date=target_date)
    generate_daily_report(cfg, target_date)
    run_silver_to_gold(cfg, target_date=target_date)
    run_forecast_features(cfg, target_date=target_date)
    publish_gold_to_clickhouse(cfg, target_date=target_date, dry_run=True)


def run_benchmark(
    cfg: BatchConfig,
    dates: List[str],
    meta: dict,
) -> dict:
    """Chạy đo đạc compaction, toàn bộ DAG tích lũy, RAM peak và kiểm chứng chạy lại idempotent."""
    first_date = dates[0]
    check_date = dates[len(dates) // 2]

    # 1. Đo bronze_to_silver trước khi gộp file nhỏ (ngày đầu)
    gc.collect()
    t0 = time.perf_counter()
    process_dataset(cfg, "station_status", target_date=first_date)
    b2s_before_sec = time.perf_counter() - t0

    # 2. Gộp file Parquet nhỏ ở Bronze (compact_bronze_day) cho tất cả ngày
    t_c0 = time.perf_counter()
    compact_stats = [compact_bronze_day(cfg, "station_status", d) for d in dates]
    compact_sec = time.perf_counter() - t_c0
    files_before = sum(c["files_before"] for c in compact_stats)
    files_after = sum(c["files_after"] for c in compact_stats)
    bytes_before = sum(c["bytes_before"] for c in compact_stats)
    bytes_after = sum(c["bytes_after"] for c in compact_stats)

    # 3. Đo bronze_to_silver ngày đầu sau khi gộp file
    gc.collect()
    t0 = time.perf_counter()
    process_dataset(cfg, "station_status", target_date=first_date)
    b2s_after_sec = time.perf_counter() - t0

    # 4. Chạy toàn bộ DAG trên dữ liệu tích lũy (không bật tracemalloc để đo thời gian thực)
    stages: List[dict] = []

    gc.collect()
    t0 = time.perf_counter()
    b2s_all = [process_dataset(cfg, ds, target_date=None) for ds in ALL_DATASETS]
    dt_b2s = time.perf_counter() - t0
    s_fs, s_root = resolve_pyarrow_fs_and_path(cfg, "silver", "station_status")
    s_files, s_mb = _dir_file_stats(s_fs, s_root)
    stages.append({
        "stage": "bronze_to_silver (all datasets)",
        "seconds": round(dt_b2s, 3),
        "rows": sum(x["silver_rows_written"] for x in b2s_all),
        "files": s_files,
        "size_mb": round(s_mb, 2),
    })

    gc.collect()
    t0 = time.perf_counter()
    dq_reports = [generate_daily_report(cfg, d) for d in dates]
    dt_dq = time.perf_counter() - t0
    dq_fs, dq_root = resolve_pyarrow_fs_and_path(cfg, "gold", "dq_reports")
    dq_files, dq_mb = _dir_file_stats(dq_fs, dq_root)
    stages.append({
        "stage": f"data_quality ({len(dates)} ngày)",
        "seconds": round(dt_dq, 3),
        "rows": sum(r["datasets"]["station_status"]["bronze_rows"] for r in dq_reports),
        "files": dq_files,
        "size_mb": round(dq_mb, 2),
    })

    gc.collect()
    t0 = time.perf_counter()
    g_stats = run_silver_to_gold(cfg, target_date=None)
    dt_gold = time.perf_counter() - t0
    h_fs, h_root = resolve_pyarrow_fs_and_path(cfg, "gold", "station_hourly")
    h_files, h_mb = _dir_file_stats(h_fs, h_root)
    stages.append({
        "stage": "silver_to_gold (hourly + profile)",
        "seconds": round(dt_gold, 3),
        "rows": int(g_stats["hourly_rows_written"]),
        "files": h_files,
        "size_mb": round(h_mb, 2),
    })

    gc.collect()
    t0 = time.perf_counter()
    f_stats = run_forecast_features(cfg, target_date=None)
    dt_feat = time.perf_counter() - t0
    f_fs, f_root = resolve_pyarrow_fs_and_path(cfg, "gold", "forecast_features")
    f_files, f_mb = _dir_file_stats(f_fs, f_root)
    stages.append({
        "stage": "forecast_features (5-min grid)",
        "seconds": round(dt_feat, 3),
        "rows": int(f_stats["feature_rows_written"]),
        "files": f_files,
        "size_mb": round(f_mb, 2),
    })

    gc.collect()
    t0 = time.perf_counter()
    ch_stats = publish_gold_to_clickhouse(cfg, target_date=None, dry_run=True)
    dt_ch = time.perf_counter() - t0
    stages.append({
        "stage": "gold_to_clickhouse (--dry-run)",
        "seconds": round(dt_ch, 3),
        "rows": int(ch_stats["flow_rows_prepared"]),
        "files": 0,
        "size_mb": 0.0,
    })

    # 5. Đo RAM peak đại diện trên 1 ngày bằng tracemalloc (tách riêng khỏi thời gian thực)
    gc.collect()
    tracemalloc.start()
    _run_day_dag(cfg, check_date)
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    peak_ram_mb = round(peak_bytes / (1024 * 1024), 1)

    # 6. Kiểm chứng idempotent khi chạy lại toàn bộ DAG cho cùng 1 ngày
    snap1 = _snapshot_day(cfg, check_date)
    _run_day_dag(cfg, check_date)
    snap2 = _snapshot_day(cfg, check_date)

    zero_dups = all(
        v.get("duplicates", 0) == 0
        for v in snap2.values()
        if isinstance(v, dict) and "duplicates" in v
    )
    idempotent = (snap1 == snap2) and zero_dups

    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "environment": {
            "python": platform.python_version(),
            "os": platform.platform(),
            "cpus": os.cpu_count(),
            "backend": cfg.storage.backend,
        },
        "meta": meta,
        "dates": dates,
        "idempotency_date": check_date,
        "compaction": {
            "files_before": files_before,
            "files_after": files_after,
            "bytes_before_mb": round(bytes_before / (1024 * 1024), 2),
            "bytes_after_mb": round(bytes_after / (1024 * 1024), 2),
            "compact_seconds": round(compact_sec, 3),
            "b2s_day1_before_s": round(b2s_before_sec, 3),
            "b2s_day1_after_s": round(b2s_after_sec, 3),
        },
        "stages": stages,
        "total_dag_seconds": round(sum(s["seconds"] for s in stages), 3),
        "peak_ram_1day_mb": peak_ram_mb,
        "idempotent": idempotent,
        "zero_duplicates": zero_dups,
        "snapshot_after_rerun": snap2,
    }


def render_markdown_report(result: dict) -> str:
    env = result["environment"]
    meta = result["meta"]
    comp = result["compaction"]
    lines = [
        "# Kết quả đo và tối ưu Batch Layer (BAT-T7)",
        "",
        f"Đo lúc {result['generated_at']}, Python {env['python']}, {env['os']}, {env['cpus']} CPU, backend `{env['backend']}`.",
        "",
        f"Dữ liệu chạy thử: {len(result['dates'])} ngày liên tiếp (`{result['dates'][0]}` → `{result['dates'][-1]}`), "
        f"{meta.get('stations', 'N/A')} trạm, chu kỳ {meta.get('interval_min', 'N/A')} phút "
        f"(tổng {meta.get('bronze_rows', {}).get('station_status', 0):,} dòng `station_status`, "
        f"{meta.get('bronze_rows', {}).get('station_information', 0):,} dòng `station_information`, "
        f"{meta.get('bronze_rows', {}).get('weather', 0):,} dòng `weather`).",
        "",
        "## 1. Tối ưu kích thước file và gộp partition Bronze (`compact_bronze_day`)",
        "",
        "| Chỉ số | Trước gộp | Sau gộp |",
        "|---|---:|---:|",
        f"| Tổng số file Parquet Bronze (`station_status`) | {comp['files_before']} | {comp['files_after']} |",
        f"| Dung lượng Bronze (`station_status`, Snappy) | {comp['bytes_before_mb']:.2f} MB | {comp['bytes_after_mb']:.2f} MB |",
        f"| Thời gian `bronze_to_silver` ngày đầu | {comp['b2s_day1_before_s']:.3f}s | {comp['b2s_day1_after_s']:.3f}s |",
        "",
        f"Thời gian chạy `compact_bronze_day` cho {len(result['dates'])} ngày: **{comp['compact_seconds']:.3f}s** (`row_group_size = 128,000`, nén Snappy).",
        "",
        "## 2. Thời gian chạy toàn bộ DAG trên dữ liệu tích lũy",
        "",
        "| Bước trong DAG | Thời gian (s) | Số dòng xử lý/ghi | Số file đầu ra | Dung lượng (MB) |",
        "|---|---:|---:|---:|---:|",
    ]
    for s in result["stages"]:
        lines.append(
            f"| `{s['stage']}` | {s['seconds']:.3f} | {s['rows']:,} | {s['files']} | {s['size_mb']:.2f} |"
        )
    lines.extend([
        "",
        f"- **Tổng thời gian toàn DAG ({len(result['dates'])} ngày):** **{result['total_dag_seconds']:.3f}s**",
        f"- **RAM peak (đo riêng 1 ngày `{result['idempotency_date']}` bằng `tracemalloc`):** **{result['peak_ram_1day_mb']:.1f} MB**",
        "",
        "## 3. Kiểm chứng chạy lại Idempotent",
        "",
        f"Chạy lại toàn bộ DAG cho ngày `{result['idempotency_date']}` lần 1 và lần 2, đối chiếu số dòng, số file, số khóa trùng và tổng `rentals`/`returns`/`net_flow`:",
        "",
        f"- **Idempotent (Lần 1 == Lần 2):** **{'ĐẠT' if result['idempotent'] else 'KHÔNG ĐẠT'}**",
        f"- **Không có khóa trùng (`duplicates == 0`):** **{'ĐẠT' if result['zero_duplicates'] else 'KHÔNG ĐẠT'}**",
        "",
        "| Bảng | Số dòng | Số file | Số khóa trùng |",
        "|---|---:|---:|---:|",
    ])
    snap = result["snapshot_after_rerun"]
    for key in (
        "silver_station_status",
        "silver_station_information",
        "silver_weather",
        "gold_station_hourly",
        "gold_station_profile_24h",
        "gold_forecast_features",
    ):
        v = snap[key]
        lines.append(f"| `{key}` | {v['rows']:,} | {v['files']} | {v['duplicates']} |")
    lines.extend([
        "",
        f"Mốc T (`gold_to_clickhouse --dry-run`): `{snap['gold_to_clickhouse']['watermark_ts']}` "
        f"({snap['gold_to_clickhouse']['flow_rows_prepared']:,} dòng `station_flow_batch`).",
        "",
    ])
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T7: Benchmark DAG, compaction và kiểm chứng idempotent")
    ap.add_argument("--mode", choices=["synthetic", "existing"], default="synthetic")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--stations", type=int, default=300)
    ap.add_argument("--interval-min", type=int, default=5)
    ap.add_argument("--files-per-hour", type=int, default=4)
    ap.add_argument("--write-report", default=None, help="Đường dẫn ghi báo cáo Markdown (vd: batch/BENCHMARK.md)")
    args = ap.parse_args()

    import logging
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")

    if args.mode == "synthetic":
        start = datetime(2026, 11, 8, tzinfo=timezone.utc)
        dates = [(start + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(args.days)]
        with tempfile.TemporaryDirectory() as tmp:
            cfg = BatchConfig(
                s3=S3Config(),
                storage=StorageLayout(backend="local", local_root=Path(tmp) / "data"),
                kafka=KafkaConfig(),
            )
            ensure_local_layout(cfg)
            bronze_rows = _generate_synthetic_bronze(
                cfg, dates, stations=args.stations, interval_min=args.interval_min, files_per_hour=args.files_per_hour
            )
            result = run_benchmark(
                cfg,
                dates,
                meta={"stations": args.stations, "interval_min": args.interval_min, "bronze_rows": bronze_rows},
            )
    else:
        cfg = load_config()
        ensure_local_layout(cfg)
        dates = list_date_partitions(cfg, "silver", "station_status")
        if not dates:
            raise SystemExit("Chưa có phân vùng Silver để chạy mode=existing.")
        result = run_benchmark(cfg, dates, meta={"stations": "existing", "interval_min": "existing", "bronze_rows": {}})

    if args.write_report:
        report_path = Path(args.write_report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(render_markdown_report(result), encoding="utf-8")
        print(f"Đã ghi báo cáo: {report_path}")

    print(json.dumps(result, indent=2, ensure_ascii=False))
    if not result["idempotent"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
