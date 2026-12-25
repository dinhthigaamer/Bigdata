"""BAT-T5: Tổng hợp dữ liệu từ Silver sang Gold (`station_hourly` và `station_profile_24h`)."""
import argparse
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

import pandas as pd
import pyarrow as pa

from batch.config import (
    MAX_GAP_MINUTES_FOR_DELTA,
    POLL_INTERVAL_MINUTES,
    TRUCK_DELTA_THRESHOLD,
    BatchConfig,
    load_config,
)
from batch.storage import (
    ensure_local_layout,
    list_date_partitions,
    read_parquet_dir,
    resolve_pyarrow_fs_and_path,
    write_parquet_partition_atomic,
)
from common.virtual_station import get_operator

log = logging.getLogger("gbfs.batch.gold")

HOURLY_COLUMNS = [
    "system_id",
    "station_id",
    "event_date",
    "hour_utc",
    "obs_count",
    "rentals",
    "returns",
    "net_flow",
    "avg_bikes_available",
    "min_bikes_available",
    "max_bikes_available",
    "avg_docks_available",
    "capacity",
    "occupancy_rate",
    "zero_bike_minutes",
    "zero_dock_minutes",
    "ebike_ratio",
    "truck_filter_count",
    "operator",
    "h3_cell",
    "is_virtual",
    "avg_low_battery_count",
    "avg_low_battery_ratio",
    "empty_cell_flag",
]

HOUR_COL_NAMES = [f"h{h:02d}" for h in range(24)]

PROFILE_COLUMNS = (
    [
        "system_id",
        "station_id",
        "name",
        "region_id",
        "capacity",
        "observed_hours",
        "avg_occupancy",
        "total_rentals",
        "total_returns",
        "total_zero_bike_minutes",
        "total_zero_dock_minutes",
        "total_truck_filter_count",
    ]
    + HOUR_COL_NAMES
    + ["profile_updated_at"]
)


def _latest_station_info(info_df: pd.DataFrame) -> pd.DataFrame:
    if info_df.empty:
        return pd.DataFrame(columns=["system_id", "station_id", "name", "region_id", "capacity"])
    work = info_df.copy()
    if "updated_at" in work.columns:
        work["_upd"] = pd.to_datetime(work["updated_at"], utc=True)
        work = work.sort_values("_upd")
    work = work.drop_duplicates(subset=["system_id", "station_id"], keep="last")
    for col in ("name", "region_id", "capacity"):
        if col not in work.columns:
            work[col] = None
    return work[["system_id", "station_id", "name", "region_id", "capacity"]].reset_index(drop=True)


def _load_station_info_for_date(cfg: BatchConfig, target_date: Optional[str]) -> pd.DataFrame:
    dates = list_date_partitions(cfg, "silver", "station_information")
    if not dates:
        return pd.DataFrame()
    if target_date:
        chosen = [d for d in dates if d <= target_date] or dates
    else:
        chosen = dates
    frames = []
    for d in chosen:
        fs, root = resolve_pyarrow_fs_and_path(cfg, "silver", "station_information", f"date={d}")
        df = read_parquet_dir(fs, root)
        if not df.empty:
            frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def compute_station_hourly(status_df: pd.DataFrame, info_df: pd.DataFrame) -> pd.DataFrame:
    """Tính bảng tổng hợp theo giờ (`station_hourly`) từ dữ liệu Silver `station_status`."""
    if status_df.empty:
        return pd.DataFrame(columns=HOURLY_COLUMNS)

    df = status_df.copy()
    df["last_reported"] = pd.to_datetime(df["last_reported"], utc=True)
    df = df.dropna(subset=["last_reported"]).sort_values(["system_id", "station_id", "last_reported"]).reset_index(drop=True)
    if df.empty:
        return pd.DataFrame(columns=HOURLY_COLUMNS)

    if "event_date" not in df.columns:
        df["event_date"] = df["last_reported"].dt.strftime("%Y-%m-%d")
    else:
        df["event_date"] = df["event_date"].astype(str)
    df["hour_utc"] = df["last_reported"].dt.hour.astype("int64")

    grouped = df.groupby(["system_id", "station_id"], sort=False)
    prev_bikes = grouped["num_bikes_available"].shift(1)
    prev_ts = grouped["last_reported"].shift(1)
    gap_min = (df["last_reported"] - prev_ts).dt.total_seconds() / 60.0
    valid_step = prev_ts.notna() & (gap_min > 0.0) & (gap_min <= MAX_GAP_MINUTES_FOR_DELTA)

    raw_delta = (df["num_bikes_available"] - prev_bikes).where(valid_step, 0).astype("int64")
    is_truck = valid_step & (raw_delta.abs() > TRUCK_DELTA_THRESHOLD)
    normal_step = valid_step & (~is_truck)

    df["rentals"] = (-raw_delta).clip(lower=0).where(normal_step, 0).astype("int64")
    df["returns"] = raw_delta.clip(lower=0).where(normal_step, 0).astype("int64")
    df["truck_filter_count"] = is_truck.astype("int64")

    obs_minutes = gap_min.where(valid_step, POLL_INTERVAL_MINUTES).astype("float64")
    is_installed = df["is_installed"].fillna(True).astype(bool) if "is_installed" in df.columns else True
    df["is_virtual"] = df["is_virtual"].fillna(False).astype(bool) if "is_virtual" in df.columns else False
    df["operator"] = (
        df["operator"].fillna(df["system_id"].map(get_operator))
        if "operator" in df.columns
        else df["system_id"].map(get_operator)
    )
    if "h3_cell" not in df.columns:
        df["h3_cell"] = None
    df["low_battery_count"] = (
        pd.to_numeric(df["low_battery_count"], errors="coerce").fillna(0.0)
        if "low_battery_count" in df.columns
        else 0.0
    )
    df["low_battery_ratio"] = (
        pd.to_numeric(df["low_battery_ratio"], errors="coerce").fillna(0.0)
        if "low_battery_ratio" in df.columns
        else 0.0
    )

    bikes = df["num_bikes_available"].astype("float64")
    docks = (
        pd.to_numeric(df["num_docks_available"], errors="coerce").astype("float64")
        if "num_docks_available" in df.columns
        else pd.Series(float("nan"), index=df.index, dtype="float64")
    )
    disabled_bikes = df["num_bikes_disabled"].fillna(0).astype("float64") if "num_bikes_disabled" in df.columns else 0.0
    disabled_docks = df["num_docks_disabled"].fillna(0).astype("float64") if "num_docks_disabled" in df.columns else 0.0

    df["zero_bike_minutes"] = obs_minutes.where(is_installed & (bikes == 0), 0.0)
    df["zero_dock_minutes"] = obs_minutes.where(is_installed & (~df["is_virtual"]) & docks.notna() & (docks == 0), 0.0)

    info_latest = _latest_station_info(info_df)
    if not info_latest.empty:
        cap_map = info_latest[["system_id", "station_id", "capacity"]].rename(columns={"capacity": "_info_capacity"})
        df = df.merge(cap_map, on=["system_id", "station_id"], how="left")
        eff_cap = pd.to_numeric(df["_info_capacity"], errors="coerce").astype("float64")
    else:
        eff_cap = pd.Series(float("nan"), index=df.index, dtype="float64")

    reported_total = (bikes.fillna(0) + docks.fillna(0) + disabled_bikes + disabled_docks).astype("float64")
    eff_cap = eff_cap.where(eff_cap.notna() & (eff_cap > 0), reported_total)
    eff_cap = eff_cap.where(~df["is_virtual"], float("nan"))
    df["capacity"] = eff_cap.astype("float64")

    occ = (bikes / eff_cap).where((~df["is_virtual"]) & (eff_cap > 0))
    df["occupancy_rate"] = occ.clip(lower=0.0, upper=1.0).astype("float64")

    if "num_ebikes_available" in df.columns:
        ebikes = pd.to_numeric(df["num_ebikes_available"], errors="coerce").astype("float64")
        df["ebike_ratio"] = (ebikes / bikes).where((bikes > 0) & ebikes.notna(), 0.0).clip(lower=0.0, upper=1.0)
    else:
        df["ebike_ratio"] = 0.0

    df["num_docks_available"] = docks
    df["num_bikes_available"] = bikes

    agg = (
        df.groupby(["system_id", "station_id", "event_date", "hour_utc"], as_index=False)
        .agg(
            obs_count=("station_id", "count"),
            rentals=("rentals", "sum"),
            returns=("returns", "sum"),
            avg_bikes_available=("num_bikes_available", "mean"),
            min_bikes_available=("num_bikes_available", "min"),
            max_bikes_available=("num_bikes_available", "max"),
            avg_docks_available=("num_docks_available", "mean"),
            capacity=("capacity", "max"),
            occupancy_rate=("occupancy_rate", "mean"),
            zero_bike_minutes=("zero_bike_minutes", "sum"),
            zero_dock_minutes=("zero_dock_minutes", "sum"),
            ebike_ratio=("ebike_ratio", "mean"),
            truck_filter_count=("truck_filter_count", "sum"),
            operator=("operator", "last"),
            h3_cell=("h3_cell", "last"),
            is_virtual=("is_virtual", "max"),
            avg_low_battery_count=("low_battery_count", "mean"),
            avg_low_battery_ratio=("low_battery_ratio", "mean"),
        )
    )
    agg["net_flow"] = (agg["returns"] - agg["rentals"]).astype("int64")
    agg["empty_cell_flag"] = (agg["min_bikes_available"] == 0).astype("int64")
    agg["is_virtual"] = agg["is_virtual"].astype(bool)
    agg["h3_cell"] = agg["h3_cell"].where(agg["h3_cell"].notna(), None).astype(object)
    for int_col in (
        "hour_utc",
        "obs_count",
        "rentals",
        "returns",
        "net_flow",
        "min_bikes_available",
        "max_bikes_available",
        "truck_filter_count",
        "empty_cell_flag",
    ):
        agg[int_col] = agg[int_col].astype("int64")
    for flt_col in (
        "avg_bikes_available",
        "avg_docks_available",
        "capacity",
        "occupancy_rate",
        "zero_bike_minutes",
        "zero_dock_minutes",
        "ebike_ratio",
        "avg_low_battery_count",
        "avg_low_battery_ratio",
    ):
        agg[flt_col] = agg[flt_col].astype("float64")
    return agg[HOURLY_COLUMNS]


def compute_station_profile_24h(hourly_df: pd.DataFrame, info_df: pd.DataFrame) -> pd.DataFrame:
    """Tổng hợp vector tỷ lệ lấp đầy 24 giờ (`h00`..`h23`) cho từng trạm từ bảng `station_hourly`."""
    if hourly_df.empty:
        return pd.DataFrame(columns=PROFILE_COLUMNS)

    piv = hourly_df.pivot_table(
        index=["system_id", "station_id"],
        columns="hour_utc",
        values="occupancy_rate",
        aggfunc="mean",
    )
    for h in range(24):
        if h not in piv.columns:
            piv[h] = float("nan")
    piv = piv[list(range(24))]
    piv.columns = HOUR_COL_NAMES

    summary = hourly_df.groupby(["system_id", "station_id"], as_index=True).agg(
        observed_hours=("hour_utc", "nunique"),
        avg_occupancy=("occupancy_rate", "mean"),
        total_rentals=("rentals", "sum"),
        total_returns=("returns", "sum"),
        total_zero_bike_minutes=("zero_bike_minutes", "sum"),
        total_zero_dock_minutes=("zero_dock_minutes", "sum"),
        total_truck_filter_count=("truck_filter_count", "sum"),
        _fallback_capacity=("capacity", "max"),
    )

    combined = summary.join(piv, how="left").reset_index()
    info_latest = _latest_station_info(info_df)
    if not info_latest.empty:
        combined = combined.merge(info_latest, on=["system_id", "station_id"], how="left")
    else:
        combined["name"] = None
        combined["region_id"] = None
        combined["capacity"] = float("nan")

    cap_series = pd.to_numeric(combined["capacity"], errors="coerce").astype("float64")
    combined["capacity"] = cap_series.where(cap_series.notna() & (cap_series > 0), combined["_fallback_capacity"])
    combined = combined.drop(columns=["_fallback_capacity"])

    combined["name"] = combined["name"].astype(object)
    combined["region_id"] = combined["region_id"].astype(object)
    combined["profile_updated_at"] = datetime.now(timezone.utc)

    for int_col in ("observed_hours", "total_rentals", "total_returns", "total_truck_filter_count"):
        combined[int_col] = combined[int_col].astype("int64")
    for flt_col in ["capacity", "avg_occupancy", "total_zero_bike_minutes", "total_zero_dock_minutes"] + HOUR_COL_NAMES:
        combined[flt_col] = pd.to_numeric(combined[flt_col], errors="coerce").astype("float64")

    return combined[PROFILE_COLUMNS]


def run_silver_to_gold(cfg: BatchConfig, target_date: Optional[str] = None, skip_profile: bool = False) -> Dict[str, object]:
    """Chạy tổng hợp Silver -> Gold (`station_hourly` + `station_profile_24h`)."""
    status_dates = list_date_partitions(cfg, "silver", "station_status")
    dates_to_process = [target_date] if target_date else status_dates

    hourly_rows_written = 0
    processed_dates: List[str] = []

    dates_set = set(status_dates)
    for ev_date in dates_to_process:
        if not ev_date:
            continue
        s_fs, s_root = resolve_pyarrow_fs_and_path(cfg, "silver", "station_status", f"date={ev_date}")
        status_df = read_parquet_dir(s_fs, s_root)
        if status_df.empty:
            continue

        # Bổ sung bản ghi cuối của ngày hôm trước để tính delta giờ 00:00 UTC không bị mất bước đầu ngày
        prev_date = (datetime.strptime(ev_date, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
        if prev_date in dates_set:
            p_fs, p_root = resolve_pyarrow_fs_and_path(cfg, "silver", "station_status", f"date={prev_date}")
            prev_df = read_parquet_dir(p_fs, p_root)
            if not prev_df.empty and "last_reported" in prev_df.columns:
                prev_tail = (
                    prev_df.assign(_lr=pd.to_datetime(prev_df["last_reported"], utc=True))
                    .sort_values("_lr")
                    .drop_duplicates(subset=["system_id", "station_id"], keep="last")
                    .drop(columns=["_lr"])
                )
                status_df = pd.concat([prev_tail, status_df], ignore_index=True)

        info_df = _load_station_info_for_date(cfg, ev_date)
        hourly_df = compute_station_hourly(status_df, info_df)
        hourly_df = hourly_df[hourly_df["event_date"] == ev_date].reset_index(drop=True)
        if hourly_df.empty:
            continue

        g_fs, g_part_dir = resolve_pyarrow_fs_and_path(cfg, "gold", "station_hourly", f"date={ev_date}")
        out_path = write_parquet_partition_atomic(
            g_fs, g_part_dir, pa.Table.from_pandas(hourly_df, preserve_index=False), filename="data.parquet"
        )
        hourly_rows_written += int(len(hourly_df))
        processed_dates.append(ev_date)
        log.info("[Gold:station_hourly:%s] +%d dòng -> %s", ev_date, len(hourly_df), out_path)

    # Tái tổng hợp station_profile_24h từ toàn bộ station_hourly đang có
    profile_rows = 0
    if not skip_profile:
        h_fs, h_root = resolve_pyarrow_fs_and_path(cfg, "gold", "station_hourly")
        all_hourly_df = read_parquet_dir(h_fs, h_root)
        if not all_hourly_df.empty:
            all_info_df = _load_station_info_for_date(cfg, None)
            profile_df = compute_station_profile_24h(all_hourly_df, all_info_df)

            p_fs, p_dir = resolve_pyarrow_fs_and_path(cfg, "gold", "station_profile_24h")
            profile_path = write_parquet_partition_atomic(
                p_fs, p_dir, pa.Table.from_pandas(profile_df, preserve_index=False), filename="data.parquet"
            )
            profile_rows = int(len(profile_df))
            log.info("[Gold:station_profile_24h] %d trạm -> %s", profile_rows, profile_path)

    return {
        "dates_processed": processed_dates,
        "hourly_rows_written": hourly_rows_written,
        "profile_stations_written": profile_rows,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T5: Tổng hợp Silver -> Gold (station_hourly & station_profile_24h)")
    ap.add_argument("--date", default=None, help="Ngày cần tổng hợp (YYYY-MM-DD); bỏ trống để chạy tất cả ngày Silver")
    ap.add_argument("--skip-profile", action="store_true", help="Bỏ qua tái tổng hợp station_profile_24h")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    ensure_local_layout(cfg)
    stats = run_silver_to_gold(cfg, target_date=args.date, skip_profile=args.skip_profile)
    print("\nTổng kết silver_to_gold:", json.dumps(stats, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
