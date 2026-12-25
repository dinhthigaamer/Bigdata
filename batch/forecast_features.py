"""BAT-T6: Tạo bảng Gold đặc trưng ML (`forecast_features`) có chống rò rỉ tương lai."""
import argparse
import json
import logging
import math
from datetime import datetime, timedelta
from typing import Dict, List, Optional

import pandas as pd
import pyarrow as pa

from batch.config import (
    FEATURE_BUCKET_MINUTES,
    SYSTEM_TO_LOCATION,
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

log = logging.getLogger("gbfs.batch.features")

FEATURE_COLUMNS = [
    "system_id",
    "station_id",
    "location_id",
    "event_date",
    "feature_ts",
    "bikes_available",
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
    "hour_utc",
    "minute_utc",
    "day_of_week",
    "is_weekend",
    "sin_hour",
    "cos_hour",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
    "label_bikes_15m",
    "label_bikes_30m",
    "label_bikes_60m",
]

WEATHER_FEATURE_COLS = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)


def _to_utc_us(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True).dt.as_unit("us")


def _latest_station_info(info_df: pd.DataFrame) -> pd.DataFrame:
    if info_df.empty:
        return pd.DataFrame(columns=["system_id", "station_id", "capacity"])
    work = info_df.copy()
    work["system_id"] = work["system_id"].astype(str)
    work["station_id"] = work["station_id"].astype(str)
    if "updated_at" in work.columns:
        work["_upd"] = _to_utc_us(work["updated_at"])
        work = work.sort_values("_upd")
    work = work.drop_duplicates(subset=["system_id", "station_id"], keep="last")
    if "capacity" not in work.columns:
        work["capacity"] = float("nan")
    return work[["system_id", "station_id", "capacity"]].reset_index(drop=True)


def _asof_station_bikes(
    base: pd.DataFrame,
    status_sorted: pd.DataFrame,
    offset_minutes: int,
    tolerance_minutes: int,
) -> pd.Series:
    """Tra cứu số xe tại `feature_ts + offset_minutes` theo chiều backward (strictly <= mốc tìm)."""
    probe = pd.DataFrame({
        "_row_id": base.index,
        "system_id": base["system_id"],
        "station_id": base["station_id"],
        "lookup_ts": (base["feature_ts"] + pd.Timedelta(minutes=offset_minutes)).dt.as_unit("us"),
    }).sort_values(["lookup_ts", "system_id", "station_id"], kind="mergesort")

    lookup_ref = status_sorted[["system_id", "station_id", "last_reported", "bikes_available"]]
    merged = pd.merge_asof(
        probe,
        lookup_ref,
        left_on="lookup_ts",
        right_on="last_reported",
        by=["system_id", "station_id"],
        direction="backward",
        tolerance=pd.Timedelta(minutes=tolerance_minutes),
    )
    return merged.set_index("_row_id")["bikes_available"].reindex(base.index).astype("float64")


def _prepare_weather_table(weather_df: pd.DataFrame) -> pd.DataFrame:
    if weather_df.empty:
        return pd.DataFrame()
    w = weather_df.copy()
    w["location_id"] = w["location_id"].fillna("").astype(str)
    w["weather_time"] = _to_utc_us(w["time"])
    w["_is_observed"] = (w["data_type"].astype(str) == "observed").astype(int) if "data_type" in w.columns else 0
    if "fetch_time" in w.columns:
        w["_fetch"] = _to_utc_us(w["fetch_time"])
        w = w.sort_values(["_is_observed", "_fetch"])
    else:
        w = w.sort_values(["_is_observed"])
    w = w.drop_duplicates(subset=["location_id", "weather_time"], keep="last")
    for col in WEATHER_FEATURE_COLS:
        w[col] = pd.to_numeric(w[col], errors="coerce").astype("float64") if col in w.columns else float("nan")
    keep_cols = ["location_id", "weather_time"] + list(WEATHER_FEATURE_COLS)
    return w[keep_cols].sort_values(["weather_time", "location_id"], kind="mergesort").reset_index(drop=True)


def build_forecast_features_for_date(
    status_df: pd.DataFrame,
    info_df: pd.DataFrame,
    weather_df: pd.DataFrame,
    target_date: str,
    bucket_minutes: int = FEATURE_BUCKET_MINUTES,
) -> pd.DataFrame:
    """Xây bảng đặc trưng dự báo 5 phút cho `target_date` từ Silver (`lag`, `thời tiết`, `nhãn 15/30/60p`)."""
    if status_df.empty:
        return pd.DataFrame(columns=FEATURE_COLUMNS)

    st = status_df.copy()
    st["system_id"] = st["system_id"].astype(str)
    st["station_id"] = st["station_id"].astype(str)
    st["last_reported"] = _to_utc_us(st["last_reported"])
    st = st.dropna(subset=["last_reported"]).copy()
    if st.empty:
        return pd.DataFrame(columns=FEATURE_COLUMNS)

    st["bikes_available"] = pd.to_numeric(st["num_bikes_available"], errors="coerce").astype("float64")
    st["docks_available"] = (
        pd.to_numeric(st["num_docks_available"], errors="coerce").astype("float64")
        if "num_docks_available" in st.columns
        else 0.0
    )
    st["ebikes_available"] = (
        pd.to_numeric(st["num_ebikes_available"], errors="coerce").astype("float64")
        if "num_ebikes_available" in st.columns
        else 0.0
    )
    disabled_b = pd.to_numeric(st["num_bikes_disabled"], errors="coerce").fillna(0.0) if "num_bikes_disabled" in st.columns else 0.0
    disabled_d = pd.to_numeric(st["num_docks_disabled"], errors="coerce").fillna(0.0) if "num_docks_disabled" in st.columns else 0.0
    st["is_virtual"] = (
        st["is_virtual"].fillna(False).astype(bool)
        if "is_virtual" in st.columns
        else False
    )
    st["reported_total"] = (st["bikes_available"].fillna(0.0) + st["docks_available"].fillna(0.0) + disabled_b + disabled_d).astype("float64")

    st = st.sort_values(["last_reported", "system_id", "station_id"], kind="mergesort").drop_duplicates(
        subset=["system_id", "station_id", "last_reported"],
        keep="last",
    ).reset_index(drop=True)

    target_mask = st["last_reported"].dt.strftime("%Y-%m-%d") == target_date
    day_obs = st.loc[target_mask, ["system_id", "station_id", "last_reported"]]
    if day_obs.empty:
        return pd.DataFrame(columns=FEATURE_COLUMNS)

    freq = f"{bucket_minutes}min"
    floored = day_obs.assign(feature_ts=day_obs["last_reported"].dt.floor(freq).dt.as_unit("us"))
    ceiled = day_obs.assign(feature_ts=day_obs["last_reported"].dt.ceil(freq).dt.as_unit("us"))
    grid = pd.concat(
        [floored[["system_id", "station_id", "feature_ts"]], ceiled[["system_id", "station_id", "feature_ts"]]],
        ignore_index=True,
    )
    grid = grid[grid["feature_ts"].dt.strftime("%Y-%m-%d") == target_date]
    grid = grid.drop_duplicates(subset=["system_id", "station_id", "feature_ts"]).sort_values(
        ["feature_ts", "system_id", "station_id"],
        kind="mergesort",
    ).reset_index(drop=True)
    if grid.empty:
        return pd.DataFrame(columns=FEATURE_COLUMNS)

    cur_cols = ["system_id", "station_id", "last_reported", "bikes_available", "docks_available", "ebikes_available", "reported_total", "is_virtual"]
    base = pd.merge_asof(
        grid,
        st[cur_cols],
        left_on="feature_ts",
        right_on="last_reported",
        by=["system_id", "station_id"],
        direction="backward",
        tolerance=pd.Timedelta(minutes=15),
    )
    base = base.dropna(subset=["bikes_available"]).sort_values(["feature_ts", "system_id", "station_id"], kind="mergesort").reset_index(drop=True)
    if base.empty:
        return pd.DataFrame(columns=FEATURE_COLUMNS)

    base["event_date"] = target_date
    base["location_id"] = base["system_id"].map(SYSTEM_TO_LOCATION).fillna("").astype(str)

    info_latest = _latest_station_info(info_df)
    if not info_latest.empty:
        base = base.merge(info_latest, on=["system_id", "station_id"], how="left")
        cap = pd.to_numeric(base["capacity"], errors="coerce").astype("float64")
    else:
        cap = pd.Series(float("nan"), index=base.index, dtype="float64")
    is_virt = base["is_virtual"].fillna(False).astype(bool)
    eff_cap = cap.where(cap.notna() & (cap > 0), base["reported_total"])
    eff_cap = eff_cap.where(~is_virt, float("nan"))
    base["capacity"] = eff_cap.astype("float64")
    base["occupancy_rate"] = (base["bikes_available"] / eff_cap).where((~is_virt) & (eff_cap > 0)).clip(lower=0.0, upper=1.0).astype("float64")

    for lag_m in (5, 15, 30, 60):
        base[f"lag_{lag_m}m_bikes"] = _asof_station_bikes(base, st, offset_minutes=-lag_m, tolerance_minutes=10)

    base["delta_15m_bikes"] = (base["bikes_available"] - base["lag_15m_bikes"]).astype("float64")
    base["delta_30m_bikes"] = (base["bikes_available"] - base["lag_30m_bikes"]).astype("float64")
    base["rolling_mean_30m_bikes"] = base[["bikes_available", "lag_5m_bikes", "lag_15m_bikes", "lag_30m_bikes"]].mean(axis=1).astype("float64")

    base["hour_utc"] = base["feature_ts"].dt.hour.astype("int64")
    base["minute_utc"] = base["feature_ts"].dt.minute.astype("int64")
    base["day_of_week"] = base["feature_ts"].dt.dayofweek.astype("int64")
    base["is_weekend"] = (base["day_of_week"] >= 5).astype("int64")
    angle = 2.0 * math.pi * (base["hour_utc"] + base["minute_utc"] / 60.0) / 24.0
    base["sin_hour"] = angle.map(math.sin).astype("float64")
    base["cos_hour"] = angle.map(math.cos).astype("float64")

    w_clean = _prepare_weather_table(weather_df)
    if w_clean.empty:
        for col in WEATHER_FEATURE_COLS:
            base[col] = float("nan")
    else:
        base = base.sort_values(["feature_ts", "location_id"], kind="mergesort").reset_index(drop=True)
        base = pd.merge_asof(
            base,
            w_clean,
            left_on="feature_ts",
            right_on="weather_time",
            by="location_id",
            direction="backward",
            tolerance=pd.Timedelta(hours=6),
        ).drop(columns=["weather_time"])

    for horizon_m in (15, 30, 60):
        base[f"label_bikes_{horizon_m}m"] = _asof_station_bikes(base, st, offset_minutes=horizon_m, tolerance_minutes=5)

    return base.sort_values(["system_id", "station_id", "feature_ts"]).reset_index(drop=True)[FEATURE_COLUMNS]


def _load_neighbor_dates(cfg: BatchConfig, dataset: str, dates: List[str]) -> pd.DataFrame:
    frames = []
    for d in dates:
        fs, root = resolve_pyarrow_fs_and_path(cfg, "silver", dataset, f"date={d}")
        df = read_parquet_dir(fs, root)
        if not df.empty:
            frames.append(df)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def run_forecast_features(
    cfg: BatchConfig,
    target_date: Optional[str] = None,
    bucket_minutes: int = FEATURE_BUCKET_MINUTES,
) -> Dict[str, object]:
    """Sinh `gold/forecast_features/date=YYYY-MM-DD/data.parquet` từ Silver."""
    status_dates = list_date_partitions(cfg, "silver", "station_status")
    weather_dates = set(list_date_partitions(cfg, "silver", "weather"))
    info_dates = list_date_partitions(cfg, "silver", "station_information")
    status_set = set(status_dates)

    dates_to_process = [target_date] if target_date else status_dates
    rows_written = 0
    processed_dates: List[str] = []

    for ev_date in dates_to_process:
        if not ev_date:
            continue
        dt = datetime.strptime(ev_date, "%Y-%m-%d")
        prev_date = (dt - timedelta(days=1)).strftime("%Y-%m-%d")
        next_date = (dt + timedelta(days=1)).strftime("%Y-%m-%d")

        # Đọc kèm ngày liền trước/sau để giữ lag 60p và nhãn +60p qua ranh giới 00:00 UTC
        st_dates = [d for d in (prev_date, ev_date, next_date) if d in status_set]
        status_df = _load_neighbor_dates(cfg, "station_status", st_dates)
        if status_df.empty:
            continue

        chosen_info = [d for d in info_dates if d <= ev_date] or info_dates
        info_df = _load_neighbor_dates(cfg, "station_information", chosen_info)

        w_dates = [d for d in (prev_date, ev_date) if d in weather_dates]
        weather_df = _load_neighbor_dates(cfg, "weather", w_dates)

        feat_df = build_forecast_features_for_date(
            status_df=status_df,
            info_df=info_df,
            weather_df=weather_df,
            target_date=ev_date,
            bucket_minutes=bucket_minutes,
        )
        if feat_df.empty:
            continue

        g_fs, g_dir = resolve_pyarrow_fs_and_path(cfg, "gold", "forecast_features", f"date={ev_date}")
        out_path = write_parquet_partition_atomic(
            g_fs, g_dir, pa.Table.from_pandas(feat_df, preserve_index=False), filename="data.parquet"
        )
        rows_written += int(len(feat_df))
        processed_dates.append(ev_date)
        log.info("[Gold:forecast_features:%s] +%d dòng -> %s", ev_date, len(feat_df), out_path)

    return {
        "dates_processed": processed_dates,
        "feature_rows_written": rows_written,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T6: Tạo bảng đặc trưng ML forecast_features")
    ap.add_argument("--date", default=None, help="Ngày cần tạo đặc trưng (YYYY-MM-DD)")
    ap.add_argument("--bucket-minutes", type=int, default=FEATURE_BUCKET_MINUTES)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    ensure_local_layout(cfg)
    stats = run_forecast_features(cfg, target_date=args.date, bucket_minutes=args.bucket_minutes)
    print("\nTổng kết forecast_features:", json.dumps(stats, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
