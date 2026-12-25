"""ML-02: Shared feature engineering module (batch & online/real-time parity).

Converts raw station_status, station_info, and weather tables into the
5-minute resolution feature table defined in `ml/feature_schema.json`.
Both the batch path (`build_features_batch`) and the single-timestamp path
(`build_features_at`) share the exact same core computation so they produce
identical feature values at any timestamp `t`.
"""
from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Optional, Union

import pandas as pd

from batch.config import FEATURE_BUCKET_MINUTES, SYSTEM_TO_LOCATION

SCHEMA_PATH = Path(__file__).resolve().parent / "feature_schema.json"

IDENTIFIER_COLUMNS = [
    "system_id",
    "station_id",
    "location_id",
    "event_date",
    "feature_ts",
]

MODEL_FEATURE_COLUMNS = [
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
]

LABEL_COLUMNS = [
    "label_bikes_15m",
    "label_bikes_30m",
    "label_bikes_60m",
]

ALL_FEATURE_COLUMNS = IDENTIFIER_COLUMNS + MODEL_FEATURE_COLUMNS + LABEL_COLUMNS

WEATHER_FEATURE_COLS = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)


def load_feature_schema() -> dict:
    """Load `ml/feature_schema.json`."""
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


def _to_utc_us(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True).dt.as_unit("us")


def _parse_ts(ts: Union[str, pd.Timestamp]) -> pd.Timestamp:
    parsed = pd.Timestamp(ts)
    if parsed.tzinfo is None:
        parsed = parsed.tz_localize("UTC")
    else:
        parsed = parsed.tz_convert("UTC")
    return parsed.as_unit("us")


def _prepare_status_table(status_df: pd.DataFrame) -> pd.DataFrame:
    if status_df.empty:
        return pd.DataFrame()
    st = status_df.copy()
    st["system_id"] = st["system_id"].astype(str)
    st["station_id"] = st["station_id"].astype(str)
    st["last_reported"] = _to_utc_us(st["last_reported"])
    st = st.dropna(subset=["last_reported"]).copy()
    if st.empty:
        return st

    bikes_col = "num_bikes_available" if "num_bikes_available" in st.columns else "bikes_available"
    st["bikes_available"] = pd.to_numeric(st[bikes_col], errors="coerce").astype("float64")
    docks_col = "num_docks_available" if "num_docks_available" in st.columns else "docks_available"
    st["docks_available"] = (
        pd.to_numeric(st[docks_col], errors="coerce").astype("float64")
        if docks_col in st.columns
        else 0.0
    )
    ebikes_col = "num_ebikes_available" if "num_ebikes_available" in st.columns else "ebikes_available"
    st["ebikes_available"] = (
        pd.to_numeric(st[ebikes_col], errors="coerce").astype("float64")
        if ebikes_col in st.columns
        else 0.0
    )
    disabled_b = (
        pd.to_numeric(st["num_bikes_disabled"], errors="coerce").fillna(0.0)
        if "num_bikes_disabled" in st.columns
        else 0.0
    )
    disabled_d = (
        pd.to_numeric(st["num_docks_disabled"], errors="coerce").fillna(0.0)
        if "num_docks_disabled" in st.columns
        else 0.0
    )
    st["is_virtual"] = (
        st["is_virtual"].fillna(False).astype(bool)
        if "is_virtual" in st.columns
        else False
    )
    st["reported_total"] = (
        st["bikes_available"].fillna(0.0) + st["docks_available"].fillna(0.0) + disabled_b + disabled_d
    ).astype("float64")

    return (
        st.sort_values(["last_reported", "system_id", "station_id"], kind="mergesort")
        .drop_duplicates(subset=["system_id", "station_id", "last_reported"], keep="last")
        .reset_index(drop=True)
    )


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


def _asof_station_bikes(
    base: pd.DataFrame,
    status_sorted: pd.DataFrame,
    offset_minutes: int,
    tolerance_minutes: int,
) -> pd.Series:
    """Backward as-of lookup of `bikes_available` at `feature_ts + offset_minutes`."""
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


def _compute_features_for_grid(
    grid: pd.DataFrame,
    st: pd.DataFrame,
    info_df: pd.DataFrame,
    weather_df: pd.DataFrame,
    include_labels: bool = True,
) -> pd.DataFrame:
    """Core shared feature computation for a given (system_id, station_id, feature_ts) grid."""
    out_cols = ALL_FEATURE_COLUMNS if include_labels else IDENTIFIER_COLUMNS + MODEL_FEATURE_COLUMNS
    if grid.empty or st.empty:
        return pd.DataFrame(columns=out_cols)

    cur_cols = [
        "system_id",
        "station_id",
        "last_reported",
        "bikes_available",
        "docks_available",
        "ebikes_available",
        "reported_total",
        "is_virtual",
    ]
    base = pd.merge_asof(
        grid.sort_values(["feature_ts", "system_id", "station_id"], kind="mergesort").reset_index(drop=True),
        st[cur_cols],
        left_on="feature_ts",
        right_on="last_reported",
        by=["system_id", "station_id"],
        direction="backward",
        tolerance=pd.Timedelta(minutes=15),
    )
    base = (
        base.dropna(subset=["bikes_available"])
        .sort_values(["feature_ts", "system_id", "station_id"], kind="mergesort")
        .reset_index(drop=True)
    )
    if base.empty:
        return pd.DataFrame(columns=out_cols)

    base["event_date"] = base["feature_ts"].dt.strftime("%Y-%m-%d")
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
    base["occupancy_rate"] = (
        (base["bikes_available"] / eff_cap)
        .where((~is_virt) & (eff_cap > 0))
        .clip(lower=0.0, upper=1.0)
        .astype("float64")
    )

    for lag_m in (5, 15, 30, 60):
        base[f"lag_{lag_m}m_bikes"] = _asof_station_bikes(base, st, offset_minutes=-lag_m, tolerance_minutes=10)

    base["delta_15m_bikes"] = (base["bikes_available"] - base["lag_15m_bikes"]).astype("float64")
    base["delta_30m_bikes"] = (base["bikes_available"] - base["lag_30m_bikes"]).astype("float64")
    base["rolling_mean_30m_bikes"] = (
        base[["bikes_available", "lag_5m_bikes", "lag_15m_bikes", "lag_30m_bikes"]].mean(axis=1).astype("float64")
    )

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

    if include_labels:
        for horizon_m in (15, 30, 60):
            base[f"label_bikes_{horizon_m}m"] = _asof_station_bikes(
                base, st, offset_minutes=horizon_m, tolerance_minutes=5
            )

    return base.sort_values(["system_id", "station_id", "feature_ts"]).reset_index(drop=True)[out_cols]


def build_features_at(
    status_df: pd.DataFrame,
    info_df: pd.DataFrame,
    weather_df: pd.DataFrame,
    t: Union[str, pd.Timestamp],
    bucket_minutes: int = FEATURE_BUCKET_MINUTES,
    include_labels: bool = False,
) -> pd.DataFrame:
    """Build features at a single timestamp `t` (online/real-time inference path).

    Strictly filters raw inputs to `timestamp <= feature_ts` (where `feature_ts = floor(t, bucket_minutes)`)
    so no future data can leak into features.
    """
    ts = _parse_ts(t)
    feature_ts = ts.floor(f"{bucket_minutes}min").as_unit("us")

    st = _prepare_status_table(status_df)
    if st.empty:
        out_cols = ALL_FEATURE_COLUMNS if include_labels else IDENTIFIER_COLUMNS + MODEL_FEATURE_COLUMNS
        return pd.DataFrame(columns=out_cols)

    if not include_labels:
        st = st[st["last_reported"] <= feature_ts].reset_index(drop=True)

    if st.empty:
        out_cols = ALL_FEATURE_COLUMNS if include_labels else IDENTIFIER_COLUMNS + MODEL_FEATURE_COLUMNS
        return pd.DataFrame(columns=out_cols)

    stations = st[st["last_reported"] <= feature_ts][["system_id", "station_id"]].drop_duplicates()
    grid = stations.assign(feature_ts=feature_ts).reset_index(drop=True)

    w_filtered = weather_df
    if not weather_df.empty and "time" in weather_df.columns:
        w_time = _to_utc_us(weather_df["time"])
        w_filtered = weather_df[w_time <= feature_ts].copy()

    return _compute_features_for_grid(grid, st, info_df, w_filtered, include_labels=include_labels)


def build_features_batch(
    status_df: pd.DataFrame,
    info_df: pd.DataFrame,
    weather_df: pd.DataFrame,
    target_date: Optional[str] = None,
    bucket_minutes: int = FEATURE_BUCKET_MINUTES,
    include_labels: bool = True,
) -> pd.DataFrame:
    """Build features across all 5-minute grid points (or for `target_date`) for batch/training."""
    out_cols = ALL_FEATURE_COLUMNS if include_labels else IDENTIFIER_COLUMNS + MODEL_FEATURE_COLUMNS
    st = _prepare_status_table(status_df)
    if st.empty:
        return pd.DataFrame(columns=out_cols)

    if target_date is not None:
        obs = st.loc[st["last_reported"].dt.strftime("%Y-%m-%d") == target_date, ["system_id", "station_id", "last_reported"]]
    else:
        obs = st[["system_id", "station_id", "last_reported"]]

    if obs.empty:
        return pd.DataFrame(columns=out_cols)

    freq = f"{bucket_minutes}min"
    floored = obs.assign(feature_ts=obs["last_reported"].dt.floor(freq).dt.as_unit("us"))
    ceiled = obs.assign(feature_ts=obs["last_reported"].dt.ceil(freq).dt.as_unit("us"))
    grid = pd.concat(
        [floored[["system_id", "station_id", "feature_ts"]], ceiled[["system_id", "station_id", "feature_ts"]]],
        ignore_index=True,
    )
    if target_date is not None:
        grid = grid[grid["feature_ts"].dt.strftime("%Y-%m-%d") == target_date]
    grid = grid.drop_duplicates(subset=["system_id", "station_id", "feature_ts"]).reset_index(drop=True)

    return _compute_features_for_grid(grid, st, info_df, weather_df, include_labels=include_labels)
