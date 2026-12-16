"""BAT-T4: Báo cáo chất lượng dữ liệu hằng ngày (schema, trùng lặp, lỗ hổng trạm và thời tiết)."""
import argparse
import json
import logging
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pandas as pd
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from batch.config import (
    ALL_DATASETS,
    OFFLINE_STATION_MINUTES,
    SYSTEM_TO_LOCATION,
    WEATHER_SLOTS_PER_DAY,
    BatchConfig,
    load_config,
)
from batch.storage import (
    ensure_local_layout,
    list_date_partitions,
    list_parquet_files,
    parse_envelope_compat,
    read_parquet_dir,
    read_parquet_table_safe,
    resolve_pyarrow_fs_and_path,
)
from common.envelope import (
    StationInfoEnvelope,
    StationStatusEnvelope,
    WeatherEnvelope,
)

log = logging.getLogger("gbfs.batch.dq")

SUMMARY_SCHEMA = pa.schema([
    pa.field("report_date", pa.string()),
    pa.field("dataset", pa.string()),
    pa.field("bronze_rows", pa.int64()),
    pa.field("schema_valid_rows", pa.int64()),
    pa.field("schema_invalid_rows", pa.int64()),
    pa.field("schema_valid_rate", pa.float64()),
    pa.field("duplicate_count", pa.int64()),
    pa.field("duplicate_rate", pa.float64()),
    pa.field("silver_rows", pa.int64()),
    pa.field("quarantine_rows", pa.int64()),
    pa.field("quarantine_partition_rows", pa.int64()),
    pa.field("overall_status", pa.string()),
    pa.field("generated_at", pa.timestamp("us", tz="UTC")),
])


def _resolve_target_date(cfg: BatchConfig, requested_date: Optional[str]) -> str:
    if requested_date:
        datetime.strptime(requested_date, "%Y-%m-%d")
        return requested_date
    silver_dates = list_date_partitions(cfg, "silver", "station_status")
    if silver_dates:
        return silver_dates[-1]
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _extract_dedup_key(dataset: str, env) -> Tuple[tuple, Optional[str]]:
    """Validate khớp loại envelope và trả về (khóa khử trùng, event_date UTC)."""
    p = env.payload
    if dataset == "station_status":
        if not isinstance(env, StationStatusEnvelope):
            raise ValueError(f"record_type không khớp: {env.record_type}")
        if p.last_reported is None:
            raise ValueError("missing_last_reported")
        lr = p.last_reported.astimezone(timezone.utc)
        return (p.system_id, p.station_id, lr.isoformat()), lr.strftime("%Y-%m-%d")

    if dataset == "station_information":
        if not isinstance(env, StationInfoEnvelope):
            raise ValueError(f"record_type không khớp: {env.record_type}")
        ev_date = p.updated_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
        return (p.system_id, p.station_id, ev_date), ev_date

    if dataset == "weather":
        if not isinstance(env, WeatherEnvelope):
            raise ValueError(f"record_type không khớp: {env.record_type}")
        tm = p.time.astimezone(timezone.utc)
        return (p.location_id, tm.isoformat()), tm.strftime("%Y-%m-%d")

    raise ValueError(f"dataset không hợp lệ: {dataset}")


def _inspect_dataset_for_date(cfg: BatchConfig, dataset: str, target_date: str) -> dict:
    dt = datetime.strptime(target_date, "%Y-%m-%d")
    b_fs, b_root = resolve_pyarrow_fs_and_path(
        cfg,
        "bronze",
        dataset,
        f"year={dt.year:04d}",
        f"month={dt.month:02d}",
        f"day={dt.day:02d}",
    )
    bronze_files = list_parquet_files(b_fs, b_root)

    bronze_rows = 0
    schema_valid_rows = 0
    schema_invalid_rows = 0
    duplicate_count = 0
    cross_date_rows = 0
    seen_keys = set()
    errors: Counter = Counter()

    for fpath in bronze_files:
        tbl = read_parquet_table_safe(b_fs, fpath)
        if tbl is None:
            errors["corrupt_parquet_file"] += 1
            continue
        for row in tbl.to_pylist():
            bronze_rows += 1
            raw = row.get("raw_envelope") or ""
            try:
                env = parse_envelope_compat(raw)
                key, ev_date = _extract_dedup_key(dataset, env)
                schema_valid_rows += 1
                if ev_date and ev_date != target_date:
                    cross_date_rows += 1
                if key in seen_keys:
                    duplicate_count += 1
                else:
                    seen_keys.add(key)
            except Exception as exc:
                schema_invalid_rows += 1
                reason = str(exc).splitlines()[0][:120]
                errors[reason] += 1

    s_fs, s_root = resolve_pyarrow_fs_and_path(cfg, "silver", dataset, f"date={target_date}")
    silver_df = read_parquet_dir(s_fs, s_root)
    silver_rows = int(len(silver_df))

    q_fs, q_root = resolve_pyarrow_fs_and_path(cfg, "silver", "quarantine", dataset, f"date={target_date}")
    quarantine_df = read_parquet_dir(q_fs, q_root)
    quarantine_partition_rows = int(len(quarantine_df))
    if not bronze_files and quarantine_partition_rows > 0 and "error_reason" in quarantine_df.columns:
        errors.update(quarantine_df["error_reason"].astype(str).tolist())

    schema_valid_rate = round(schema_valid_rows / bronze_rows, 4) if bronze_rows > 0 else 0.0
    duplicate_rate = round(duplicate_count / schema_valid_rows, 4) if schema_valid_rows > 0 else 0.0

    return {
        "bronze_rows": bronze_rows,
        "schema_valid_rows": schema_valid_rows,
        "schema_invalid_rows": schema_invalid_rows,
        "schema_valid_rate": schema_valid_rate,
        "duplicate_count": duplicate_count,
        "duplicate_rate": duplicate_rate,
        "cross_date_rows": cross_date_rows,
        "silver_rows": silver_rows,
        "quarantine_rows": schema_invalid_rows if bronze_rows > 0 else quarantine_partition_rows,
        "quarantine_partition_rows": quarantine_partition_rows,
        "error_breakdown": dict(errors),
    }


def _compute_station_gaps(cfg: BatchConfig, target_date: str) -> dict:
    # Lấy danh mục trạm chuẩn (ưu tiên cùng ngày, lùi về ngày gần nhất nếu hôm đó chưa poll info)
    info_dates = list_date_partitions(cfg, "silver", "station_information")
    ref_date = None
    if target_date in info_dates:
        ref_date = target_date
    else:
        prior = [d for d in info_dates if d <= target_date]
        ref_date = prior[-1] if prior else (info_dates[-1] if info_dates else None)

    expected_keys = set()
    if ref_date:
        i_fs, i_root = resolve_pyarrow_fs_and_path(cfg, "silver", "station_information", f"date={ref_date}")
        info_df = read_parquet_dir(i_fs, i_root)
        if not info_df.empty:
            expected_keys = set(zip(info_df["system_id"].astype(str), info_df["station_id"].astype(str)))

    s_fs, s_root = resolve_pyarrow_fs_and_path(cfg, "silver", "station_status", f"date={target_date}")
    status_df = read_parquet_dir(s_fs, s_root)

    if status_df.empty:
        return {
            "station_info_reference_date": ref_date,
            "expected_stations": len(expected_keys),
            "reporting_stations": 0,
            "missing_stations_count": len(expected_keys),
            "station_coverage_rate": 0.0,
            "observed_hours_utc": [],
            "missing_hours_utc": list(range(24)),
            "stale_stations_count": 0,
        }

    reporting_keys = set(zip(status_df["system_id"].astype(str), status_df["station_id"].astype(str)))
    covered = len(expected_keys & reporting_keys) if expected_keys else len(reporting_keys)
    expected_count = len(expected_keys) if expected_keys else len(reporting_keys)
    coverage_rate = round(min(1.0, covered / expected_count), 4) if expected_count > 0 else 0.0

    lr_ts = pd.to_datetime(status_df["last_reported"], utc=True)
    snap_ts = pd.to_datetime(status_df["snapshot_ts"], utc=True)
    observed_hours = sorted(int(h) for h in lr_ts.dt.hour.dropna().unique().tolist())
    missing_hours = [h for h in range(24) if h not in observed_hours]

    latest_per_station = (
        status_df.assign(_lr=lr_ts, _snap=snap_ts)
        .sort_values("_lr")
        .drop_duplicates(subset=["system_id", "station_id"], keep="last")
    )
    lag_minutes = (latest_per_station["_snap"] - latest_per_station["_lr"]).dt.total_seconds() / 60.0
    stale_stations_count = int((lag_minutes > OFFLINE_STATION_MINUTES).sum())

    return {
        "station_info_reference_date": ref_date,
        "expected_stations": expected_count,
        "reporting_stations": len(reporting_keys),
        "missing_stations_count": max(0, len(expected_keys - reporting_keys)) if expected_keys else 0,
        "station_coverage_rate": coverage_rate,
        "observed_hours_utc": observed_hours,
        "missing_hours_utc": missing_hours,
        "stale_stations_count": stale_stations_count,
    }


def _compute_weather_gaps(cfg: BatchConfig, target_date: str) -> Dict[str, dict]:
    w_fs, w_root = resolve_pyarrow_fs_and_path(cfg, "silver", "weather", f"date={target_date}")
    w_df = read_parquet_dir(w_fs, w_root)

    locations = sorted(set(SYSTEM_TO_LOCATION.values()))
    if not w_df.empty and "location_id" in w_df.columns:
        for loc in w_df["location_id"].dropna().astype(str).unique():
            if loc not in locations:
                locations.append(loc)
        locations = sorted(locations)

    gaps: Dict[str, dict] = {}
    for loc in locations:
        if w_df.empty:
            sub = pd.DataFrame()
        else:
            sub = w_df[w_df["location_id"].astype(str) == loc]

        if sub.empty:
            gaps[loc] = {
                "total_rows": 0,
                "observed_rows": 0,
                "forecast_rows": 0,
                "distinct_slots": 0,
                "expected_slots": WEATHER_SLOTS_PER_DAY,
                "missing_slots": WEATHER_SLOTS_PER_DAY,
                "coverage_rate": 0.0,
                "null_counts": {"temperature_2m": 0, "precipitation": 0, "wind_speed_10m": 0},
            }
            continue

        distinct_slots = int(pd.to_datetime(sub["time"], utc=True).nunique())
        missing_slots = max(0, WEATHER_SLOTS_PER_DAY - distinct_slots)
        cov = round(min(1.0, distinct_slots / WEATHER_SLOTS_PER_DAY), 4)
        gaps[loc] = {
            "total_rows": int(len(sub)),
            "observed_rows": int((sub["data_type"] == "observed").sum()) if "data_type" in sub.columns else 0,
            "forecast_rows": int((sub["data_type"] == "forecast").sum()) if "data_type" in sub.columns else 0,
            "distinct_slots": distinct_slots,
            "expected_slots": WEATHER_SLOTS_PER_DAY,
            "missing_slots": missing_slots,
            "coverage_rate": cov,
            "null_counts": {
                col: int(sub[col].isna().sum()) if col in sub.columns else 0
                for col in ("temperature_2m", "precipitation", "wind_speed_10m")
            },
        }
    return gaps


def _evaluate_status(datasets: Dict[str, dict], station_gaps: dict, weather_gaps: Dict[str, dict], target_date: str) -> tuple[str, List[str]]:
    warnings: List[str] = []
    fail = False

    st = datasets["station_status"]
    if st["bronze_rows"] == 0 and st["silver_rows"] == 0:
        warnings.append(f"Không có dữ liệu station_status ngày {target_date}.")
        fail = True

    for ds, m in datasets.items():
        if m["bronze_rows"] == 0:
            warnings.append(f"Chưa có dữ liệu Bronze cho `{ds}` ngày {target_date}.")
        elif m["schema_valid_rate"] < 0.50:
            warnings.append(f"Tỷ lệ hợp lệ schema của `{ds}` quá thấp ({m['schema_valid_rate']:.1%}).")
            fail = True
        elif m["schema_valid_rate"] < 0.95:
            warnings.append(f"Tỷ lệ hợp lệ schema của `{ds}` dưới 95% ({m['schema_valid_rate']:.1%}).")

    if station_gaps["expected_stations"] > 0 and station_gaps["station_coverage_rate"] < 0.90:
        warnings.append(
            f"Độ phủ trạm đạt {station_gaps['station_coverage_rate']:.1%} "
            f"({station_gaps['reporting_stations']}/{station_gaps['expected_stations']})."
        )
    if station_gaps["missing_hours_utc"]:
        warnings.append(f"Thiếu {len(station_gaps['missing_hours_utc'])}/24 giờ UTC trong station_status.")
    if station_gaps["stale_stations_count"] > 0:
        warnings.append(
            f"Có {station_gaps['stale_stations_count']} trạm trễ > {OFFLINE_STATION_MINUTES} phút so với snapshot."
        )

    for loc, wg in weather_gaps.items():
        if wg["coverage_rate"] < 0.80:
            warnings.append(
                f"Thời tiết `{loc}` mới phủ {wg['distinct_slots']}/{wg['expected_slots']} mốc 15 phút ({wg['coverage_rate']:.1%})."
            )

    if fail:
        return "FAIL", warnings
    if warnings:
        return "WARN", warnings
    return "PASS", warnings


def generate_daily_report(cfg: BatchConfig, target_date: str) -> dict:
    """Tính toàn bộ chỉ số chất lượng ngày `target_date` và ghi `report.json` + `summary.parquet`."""
    now_utc = datetime.now(timezone.utc)
    datasets = {ds: _inspect_dataset_for_date(cfg, ds, target_date) for ds in ALL_DATASETS}
    station_gaps = _compute_station_gaps(cfg, target_date)
    weather_gaps = _compute_weather_gaps(cfg, target_date)
    overall_status, warnings = _evaluate_status(datasets, station_gaps, weather_gaps, target_date)

    report = {
        "report_date": target_date,
        "generated_at": now_utc.isoformat(),
        "overall_status": overall_status,
        "warnings": warnings,
        "datasets": datasets,
        "station_gaps": station_gaps,
        "weather_gaps": weather_gaps,
    }

    fs, out_dir = resolve_pyarrow_fs_and_path(cfg, "gold", "dq_reports", f"date={target_date}")
    if isinstance(fs, pafs.LocalFileSystem):
        Path(out_dir).mkdir(parents=True, exist_ok=True)

    json_path = f"{out_dir}/report.json"
    with fs.open_output_stream(json_path) as out:
        out.write(json.dumps(report, indent=2, ensure_ascii=False).encode("utf-8"))

    summary_rows = [
        {
            "report_date": target_date,
            "dataset": ds,
            "bronze_rows": int(m["bronze_rows"]),
            "schema_valid_rows": int(m["schema_valid_rows"]),
            "schema_invalid_rows": int(m["schema_invalid_rows"]),
            "schema_valid_rate": float(m["schema_valid_rate"]),
            "duplicate_count": int(m["duplicate_count"]),
            "duplicate_rate": float(m["duplicate_rate"]),
            "silver_rows": int(m["silver_rows"]),
            "quarantine_rows": int(m["quarantine_rows"]),
            "quarantine_partition_rows": int(m["quarantine_partition_rows"]),
            "overall_status": overall_status,
            "generated_at": now_utc,
        }
        for ds, m in datasets.items()
    ]
    parquet_path = f"{out_dir}/summary.parquet"
    pq.write_table(
        pa.Table.from_pylist(summary_rows, schema=SUMMARY_SCHEMA),
        parquet_path,
        filesystem=fs,
        compression="snappy",
    )
    log.info("[DQ:%s] status=%s | report=%s", target_date, overall_status, json_path)
    return report


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T4: Báo cáo chất lượng dữ liệu hằng ngày (Bronze/Silver)")
    ap.add_argument("--date", default=None, help="Ngày báo cáo (YYYY-MM-DD), mặc định chọn ngày Silver mới nhất")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    ensure_local_layout(cfg)
    target_date = _resolve_target_date(cfg, args.date)
    report = generate_daily_report(cfg, target_date)
    print(f"\n=== BÁO CÁO CHẤT LƯỢNG DỮ LIỆU NGÀY {target_date} [{report['overall_status']}] ===")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
