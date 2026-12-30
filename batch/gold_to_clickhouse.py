"""BAT-T6: Đẩy Batch View (`station_flow_batch`) và mốc T (`batch_watermark`) từ Gold vào ClickHouse."""
import argparse
import json
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

import pandas as pd

from batch.config import BatchConfig, load_config
from batch.storage import (
    ensure_local_layout,
    list_date_partitions,
    read_parquet_dir,
    resolve_pyarrow_fs_and_path,
)
from common.virtual_station import get_operator

log = logging.getLogger("gbfs.batch.clickhouse")


def hourly_df_to_flow_batch_rows(
    hourly_df: pd.DataFrame,
    computed_at: Optional[datetime] = None,
) -> List[dict]:
    """Chuyển bảng Gold `station_hourly` sang từng bản ghi khớp `bigdata.station_flow_batch`."""
    if hourly_df.empty:
        return []
    ts_now = computed_at or datetime.now(timezone.utc)
    rows: List[dict] = []

    for r in hourly_df.to_dict(orient="records"):
        ev_dt = datetime.strptime(str(r["event_date"]), "%Y-%m-%d").replace(tzinfo=timezone.utc)
        hour_ts = ev_dt + timedelta(hours=int(r["hour_utc"]))
        avg_bikes = float(r.get("avg_bikes_available") or 0.0)
        min_raw = r.get("min_bikes_available")
        max_raw = r.get("max_bikes_available")
        min_bikes = int(round(avg_bikes)) if min_raw is None or pd.isna(min_raw) else int(round(float(min_raw)))
        max_bikes = int(round(avg_bikes)) if max_raw is None or pd.isna(max_raw) else int(round(float(max_raw)))

        sys_id = str(r["system_id"])
        op_raw = r.get("operator")
        h3_raw = r.get("h3_cell")
        is_virt_raw = r.get("is_virtual")
        lb_cnt = r.get("avg_low_battery_count")
        lb_rat = r.get("avg_low_battery_ratio")

        rows.append({
            "system_id": sys_id,
            "station_id": str(r["station_id"]),
            "hour_ts": hour_ts,
            "bikes_in": max(0, int(r.get("returns") or 0)),
            "bikes_out": max(0, int(r.get("rentals") or 0)),
            "net_flow": int(r.get("net_flow") or 0),
            "avg_bikes": avg_bikes,
            "min_bikes": max(0, min_bikes),
            "max_bikes": max(0, max_bikes),
            "empty_minutes": min(60, max(0, int(round(float(r.get("zero_bike_minutes") or 0.0))))),
            "full_minutes": min(60, max(0, int(round(float(r.get("zero_dock_minutes") or 0.0))))),
            "operator": get_operator(sys_id) if op_raw is None or pd.isna(op_raw) else str(op_raw),
            "h3_cell": None if h3_raw is None or pd.isna(h3_raw) else str(h3_raw),
            "is_virtual": 0 if is_virt_raw is None or pd.isna(is_virt_raw) else (1 if bool(is_virt_raw) else 0),
            "low_battery_count": 0.0 if lb_cnt is None or pd.isna(lb_cnt) else float(lb_cnt),
            "low_battery_ratio": 0.0 if lb_rat is None or pd.isna(lb_rat) else float(lb_rat),
            "computed_at": ts_now,
        })
    return rows


def build_watermark_rows(
    flow_rows: List[dict],
    job_name: str = "station_flow_batch",
    run_id: Optional[str] = None,
    updated_at: Optional[datetime] = None,
) -> List[dict]:
    """Tạo mốc T (`max(hour_ts) + 1 giờ`) cho từng `system_id` và bản ghi tổng hợp chung."""
    if not flow_rows:
        return []
    ts_now = updated_at or datetime.now(timezone.utc)
    rid = run_id or uuid.uuid4().hex

    by_sys: Dict[str, List[dict]] = {}
    for row in flow_rows:
        by_sys.setdefault(row["system_id"], []).append(row)

    watermarks: List[dict] = []
    for sys_id, items in sorted(by_sys.items()):
        max_hour = max(item["hour_ts"] for item in items)
        watermarks.append({
            "job_name": job_name,
            "system_id": sys_id,
            "watermark_ts": max_hour + timedelta(hours=1),
            "last_run_id": rid,
            "status": "OK",
            "rows_processed": len(items),
            "updated_at": ts_now,
        })

    global_max = max(row["hour_ts"] for row in flow_rows)
    watermarks.append({
        "job_name": job_name,
        "system_id": "",
        "watermark_ts": global_max + timedelta(hours=1),
        "last_run_id": rid,
        "status": "OK",
        "rows_processed": len(flow_rows),
        "updated_at": ts_now,
    })
    return watermarks


def _create_ch_writer(cfg: BatchConfig):
    from serving.libs.ch_writer.ch_writer import ClickHouseConfig, ClickHouseWriter

    ch_cfg = ClickHouseConfig(
        host=cfg.clickhouse.host,
        port=cfg.clickhouse.port,
        username=cfg.clickhouse.user,
        password=cfg.clickhouse.password,
        database=cfg.clickhouse.database,
    )
    return ClickHouseWriter(ch_cfg)


def publish_gold_to_clickhouse(
    cfg: BatchConfig,
    target_date: Optional[str] = None,
    writer=None,
    dry_run: bool = False,
    skip_if_unreachable: bool = False,
    update_watermark: bool = True,
    chunk_size: int = 5000,
) -> dict:
    """Đọc `gold/station_hourly`, ghi `station_flow_batch` và cập nhật `batch_watermark`."""
    dates = [target_date] if target_date else list_date_partitions(cfg, "gold", "station_hourly")
    frames = []
    for d in dates:
        if not d:
            continue
        fs, root = resolve_pyarrow_fs_and_path(cfg, "gold", "station_hourly", f"date={d}")
        df = read_parquet_dir(fs, root)
        if not df.empty:
            frames.append(df)

    if not frames:
        return {
            "status": "NO_DATA",
            "dates_loaded": [],
            "flow_rows_prepared": 0,
            "flow_rows_written": 0,
            "watermark_rows_written": 0,
            "watermark_ts": None,
        }

    hourly_df = pd.concat(frames, ignore_index=True)
    now_utc = datetime.now(timezone.utc)
    flow_rows = hourly_df_to_flow_batch_rows(hourly_df, computed_at=now_utc)
    watermark_rows = (
        build_watermark_rows(flow_rows, job_name=cfg.clickhouse.job_name, updated_at=now_utc)
        if update_watermark
        else []
    )
    global_wm = next((w["watermark_ts"] for w in watermark_rows if w["system_id"] == ""), None)

    summary = {
        "status": "DRY_RUN" if dry_run else "OK",
        "dates_loaded": sorted({str(d) for d in hourly_df["event_date"].unique()}),
        "flow_rows_prepared": len(flow_rows),
        "flow_rows_written": 0,
        "watermark_rows_written": 0,
        "watermark_ts": global_wm.isoformat() if global_wm else None,
    }
    if dry_run:
        log.info("[Gold->CH] DRY_RUN: %d dòng station_flow_batch | watermark=%s", len(flow_rows), summary["watermark_ts"])
        return summary

    allow_skip = skip_if_unreachable or os.getenv("CH_SKIP_IF_UNREACHABLE", "false").lower() == "true"
    own_writer = writer is None
    active_writer = writer

    try:
        if active_writer is None:
            active_writer = _create_ch_writer(cfg)
        written_flow = 0
        for i in range(0, len(flow_rows), chunk_size):
            written_flow += active_writer.write_flow_batch(flow_rows[i : i + chunk_size])
        written_wm = active_writer.insert_rows("batch_watermark", watermark_rows) if watermark_rows else 0
        summary["flow_rows_written"] = written_flow
        summary["watermark_rows_written"] = written_wm
        log.info("[Gold->CH] Đã ghi %d dòng station_flow_batch, %d watermark (Mốc T=%s)", written_flow, written_wm, summary["watermark_ts"])
        return summary
    except Exception as exc:
        if allow_skip:
            log.warning("[Gold->CH] Bỏ qua do không kết nối được ClickHouse (%s): %s", cfg.clickhouse.host, exc)
            summary["status"] = "SKIPPED_UNREACHABLE"
            summary["error"] = str(exc)
            return summary
        raise
    finally:
        if own_writer and active_writer is not None:
            active_writer.close()


_FEATURE_NULLABLE_FLOATS = (
    "docks_available",
    "ebikes_available",
    "capacity",
    "occupancy_rate",
    "lag_5m_bikes",
    "lag_15m_bikes",
    "lag_30m_bikes",
    "lag_60m_bikes",
    "delta_15m_bikes",
    "delta_30m_bikes",
    "rolling_mean_30m_bikes",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
    "label_bikes_15m",
    "label_bikes_30m",
    "label_bikes_60m",
)


def _opt_float(val) -> Optional[float]:
    if val is None or pd.isna(val):
        return None
    return float(val)


def forecast_features_df_to_rows(
    feat_df: pd.DataFrame,
    computed_at: Optional[datetime] = None,
) -> List[dict]:
    """Chuyển bảng Gold `forecast_features` sang từng bản ghi khớp `bigdata.forecast_features_batch`."""
    if feat_df.empty:
        return []
    ts_now = computed_at or datetime.now(timezone.utc)
    rows: List[dict] = []

    for r in feat_df.to_dict(orient="records"):
        ev_date_raw = r["event_date"]
        if isinstance(ev_date_raw, str):
            ev_date = datetime.strptime(ev_date_raw[:10], "%Y-%m-%d").date()
        elif isinstance(ev_date_raw, datetime):
            ev_date = ev_date_raw.date()
        else:
            ev_date = ev_date_raw

        f_ts = pd.Timestamp(r["feature_ts"])
        if f_ts.tzinfo is None:
            f_ts = f_ts.tz_localize("UTC")
        else:
            f_ts = f_ts.tz_convert("UTC")

        row = {
            "system_id": str(r["system_id"]),
            "station_id": str(r["station_id"]),
            "location_id": "" if r.get("location_id") is None or pd.isna(r.get("location_id")) else str(r["location_id"]),
            "event_date": ev_date,
            "feature_ts": f_ts.to_pydatetime(),
            "bikes_available": float(r["bikes_available"]),
            "hour_utc": int(r["hour_utc"]),
            "minute_utc": int(r["minute_utc"]),
            "day_of_week": int(r["day_of_week"]),
            "is_weekend": int(r["is_weekend"]),
            "sin_hour": float(r["sin_hour"]),
            "cos_hour": float(r["cos_hour"]),
            "computed_at": ts_now,
        }
        for col in _FEATURE_NULLABLE_FLOATS:
            row[col] = _opt_float(r.get(col))
        rows.append(row)
    return rows


def publish_forecast_features_to_clickhouse(
    cfg: BatchConfig,
    target_date: Optional[str] = None,
    writer=None,
    dry_run: bool = False,
    skip_if_unreachable: bool = False,
    chunk_size: int = 5000,
) -> dict:
    """Đọc `gold/forecast_features` và ghi vào `bigdata.forecast_features_batch`."""
    dates = [target_date] if target_date else list_date_partitions(cfg, "gold", "forecast_features")
    frames = []
    for d in dates:
        if not d:
            continue
        fs, root = resolve_pyarrow_fs_and_path(cfg, "gold", "forecast_features", f"date={d}")
        df = read_parquet_dir(fs, root)
        if not df.empty:
            frames.append(df)

    if not frames:
        return {
            "status": "NO_DATA",
            "dates_loaded": [],
            "feature_rows_prepared": 0,
            "feature_rows_written": 0,
        }

    feat_df = pd.concat(frames, ignore_index=True)
    now_utc = datetime.now(timezone.utc)
    feat_rows = forecast_features_df_to_rows(feat_df, computed_at=now_utc)

    summary = {
        "status": "DRY_RUN" if dry_run else "OK",
        "dates_loaded": sorted({str(d) for d in feat_df["event_date"].unique()}),
        "feature_rows_prepared": len(feat_rows),
        "feature_rows_written": 0,
    }
    if dry_run:
        log.info("[Gold:features->CH] DRY_RUN: %d dòng forecast_features_batch", len(feat_rows))
        return summary

    allow_skip = skip_if_unreachable or os.getenv("CH_SKIP_IF_UNREACHABLE", "false").lower() == "true"
    own_writer = writer is None
    active_writer = writer

    try:
        if active_writer is None:
            active_writer = _create_ch_writer(cfg)
        written = 0
        for i in range(0, len(feat_rows), chunk_size):
            written += active_writer.write_forecast_features(feat_rows[i : i + chunk_size])
        summary["feature_rows_written"] = written
        log.info("[Gold:features->CH] Đã ghi %d dòng forecast_features_batch", written)
        return summary
    except Exception as exc:
        if allow_skip:
            log.warning("[Gold:features->CH] Bỏ qua do không kết nối được ClickHouse (%s): %s", cfg.clickhouse.host, exc)
            summary["status"] = "SKIPPED_UNREACHABLE"
            summary["error"] = str(exc)
            return summary
        raise
    finally:
        if own_writer and active_writer is not None:
            active_writer.close()


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T6: Đẩy Gold station_hourly và forecast_features vào ClickHouse")
    ap.add_argument("--date", default=None, help="Ngày cần đẩy (YYYY-MM-DD); bỏ trống để đẩy tất cả phân vùng")
    ap.add_argument("--dry-run", action="store_true", help="Chỉ kiểm tra dữ liệu & schema, không kết nối ClickHouse")
    ap.add_argument("--skip-if-unreachable", action="store_true", help="Không fail job nếu ClickHouse chưa bật")
    ap.add_argument("--no-watermark", action="store_true", help="Không cập nhật batch_watermark (dùng khi backfill ngày cũ)")
    ap.add_argument("--skip-features", action="store_true", help="Không đẩy gold/forecast_features vào forecast_features_batch")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    ensure_local_layout(cfg)
    result = publish_gold_to_clickhouse(
        cfg,
        target_date=args.date,
        dry_run=args.dry_run,
        skip_if_unreachable=args.skip_if_unreachable,
        update_watermark=not args.no_watermark,
    )
    if not args.skip_features:
        feat_result = publish_forecast_features_to_clickhouse(
            cfg,
            target_date=args.date,
            dry_run=args.dry_run,
            skip_if_unreachable=args.skip_if_unreachable,
        )
        result["forecast_features"] = feat_result
    print("\nTổng kết gold_to_clickhouse:", json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
