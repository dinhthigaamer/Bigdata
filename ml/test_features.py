"""ML-02 tests: Verify parity between batch and single-timestamp feature paths, and causal guarantee."""
from __future__ import annotations

import pandas as pd
import pytest

from batch.forecast_features import build_forecast_features_for_date
from ml.features import (
    ALL_FEATURE_COLUMNS,
    IDENTIFIER_COLUMNS,
    MODEL_FEATURE_COLUMNS,
    build_features_at,
    build_features_batch,
    load_feature_schema,
)


def _sample_raw_tables():
    status_df = pd.DataFrame([
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T09:00:00Z",
            "num_bikes_available": 10,
            "num_docks_available": 10,
            "num_ebikes_available": 2,
        },
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T09:30:00Z",
            "num_bikes_available": 12,
            "num_docks_available": 8,
            "num_ebikes_available": 3,
        },
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T09:45:00Z",
            "num_bikes_available": 14,
            "num_docks_available": 6,
            "num_ebikes_available": 4,
        },
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T09:55:00Z",
            "num_bikes_available": 15,
            "num_docks_available": 5,
            "num_ebikes_available": 4,
        },
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T10:00:00Z",
            "num_bikes_available": 16,
            "num_docks_available": 4,
            "num_ebikes_available": 5,
        },
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T10:15:00Z",
            "num_bikes_available": 18,
            "num_docks_available": 2,
            "num_ebikes_available": 5,
        },
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T10:30:00Z",
            "num_bikes_available": 11,
            "num_docks_available": 9,
            "num_ebikes_available": 2,
        },
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "last_reported": "2026-11-10T11:00:00Z",
            "num_bikes_available": 7,
            "num_docks_available": 13,
            "num_ebikes_available": 1,
        },
    ])
    info_df = pd.DataFrame([
        {
            "system_id": "citibike",
            "station_id": "st_1",
            "capacity": 20,
            "updated_at": "2026-11-10T00:00:00Z",
        }
    ])
    weather_df = pd.DataFrame([
        {
            "location_id": "nyc",
            "time": "2026-11-10T09:45:00Z",
            "data_type": "observed",
            "temperature_2m": 14.5,
            "relative_humidity_2m": 65.0,
            "precipitation": 0.0,
            "wind_speed_10m": 12.0,
            "weather_code": 1.0,
        },
        {
            "location_id": "nyc",
            "time": "2026-11-10T10:15:00Z",
            "data_type": "observed",
            "temperature_2m": 15.8,
            "relative_humidity_2m": 60.0,
            "precipitation": 0.2,
            "wind_speed_10m": 10.5,
            "weather_code": 2.0,
        },
    ])
    return status_df, info_df, weather_df


def test_two_paths_produce_identical_features():
    """Batch path (`build_features_batch`) and single-timestamp path (`build_features_at`) must match."""
    status_df, info_df, weather_df = _sample_raw_tables()

    batch_df = build_features_batch(status_df, info_df, weather_df, target_date="2026-11-10", include_labels=False)
    gold_df = build_forecast_features_for_date(status_df, info_df, weather_df, target_date="2026-11-10")

    check_cols = IDENTIFIER_COLUMNS + MODEL_FEATURE_COLUMNS

    # Verify batch_df matches BAT-T6 Gold output
    pd.testing.assert_frame_equal(batch_df[check_cols], gold_df[check_cols])

    # Verify single-timestamp path at t=10:00:00Z and t=10:03:00Z (floors to 10:00:00Z)
    for t_str in ("2026-11-10T10:00:00Z", "2026-11-10T10:03:00Z"):
        online_df = build_features_at(status_df, info_df, weather_df, t=t_str, include_labels=False)
        ts_1000 = pd.Timestamp("2026-11-10T10:00:00Z").as_unit("us")
        batch_slice = batch_df[batch_df["feature_ts"] == ts_1000].reset_index(drop=True)
        assert len(online_df) == 1
        pd.testing.assert_frame_equal(online_df[check_cols], batch_slice[check_cols])


def test_causal_guarantee_no_future_leakage():
    """Adding or mutating future records (> t) must not change `build_features_at(..., t)`."""
    status_df, info_df, weather_df = _sample_raw_tables()
    t_str = "2026-11-10T10:00:00Z"

    baseline = build_features_at(status_df, info_df, weather_df, t=t_str, include_labels=False)

    # Corrupt future status and weather records (> 10:00:00Z)
    status_corrupted = status_df.copy()
    future_mask = pd.to_datetime(status_corrupted["last_reported"], utc=True) > pd.Timestamp(t_str)
    status_corrupted.loc[future_mask, "num_bikes_available"] = 999

    weather_corrupted = weather_df.copy()
    w_future_mask = pd.to_datetime(weather_corrupted["time"], utc=True) > pd.Timestamp(t_str)
    weather_corrupted.loc[w_future_mask, "temperature_2m"] = -99.0

    after = build_features_at(status_corrupted, info_df, weather_corrupted, t=t_str, include_labels=False)
    pd.testing.assert_frame_equal(baseline, after)


def test_schema_alignment():
    """Output columns must match `ml/feature_schema.json`."""
    schema = load_feature_schema()
    schema_cols = (
        [c["name"] for c in schema["identifiers"]]
        + [c["name"] for c in schema["features"]]
        + [c["name"] for c in schema["targets"]]
    )
    assert schema_cols == ALL_FEATURE_COLUMNS


def test_virtual_station_nullable_capacity_and_parity():
    """Virtual stations (is_virtual=True, nullable docks/capacity) keep capacity and occupancy_rate as NaN."""
    status_df = pd.DataFrame([
        {
            "system_id": "lime_new_york",
            "station_id": "h3_882a100d67fffff",
            "last_reported": "2026-12-23T10:00:00Z",
            "num_bikes_available": 5,
            "num_docks_available": None,
            "num_ebikes_available": 5,
            "is_virtual": 1,
        },
        {
            "system_id": "lyft_nyc",
            "station_id": "st_dock_1",
            "last_reported": "2026-12-23T10:00:00Z",
            "num_bikes_available": 10,
            "num_docks_available": 10,
            "num_ebikes_available": 3,
            "is_virtual": 0,
        },
    ])
    info_df = pd.DataFrame([
        {"system_id": "lime_new_york", "station_id": "h3_882a100d67fffff", "capacity": None},
        {"system_id": "lyft_nyc", "station_id": "st_dock_1", "capacity": 20},
    ])
    weather_df = pd.DataFrame([
        {
            "location_id": "nyc",
            "time": "2026-12-23T09:45:00Z",
            "data_type": "observed",
            "temperature_2m": 5.0,
            "relative_humidity_2m": 70.0,
            "precipitation": 0.0,
            "wind_speed_10m": 10.0,
            "weather_code": 3.0,
        },
    ])

    check_cols = IDENTIFIER_COLUMNS + MODEL_FEATURE_COLUMNS
    batch_df = build_features_batch(status_df, info_df, weather_df, target_date="2026-12-23", include_labels=False)
    gold_df = build_forecast_features_for_date(status_df, info_df, weather_df, target_date="2026-12-23")
    online_df = build_features_at(status_df, info_df, weather_df, t="2026-12-23T10:02:00Z", include_labels=False)

    pd.testing.assert_frame_equal(batch_df[check_cols], gold_df[check_cols])
    pd.testing.assert_frame_equal(online_df[check_cols], batch_df[check_cols])

    virt = online_df[online_df["station_id"] == "h3_882a100d67fffff"].iloc[0]
    dock = online_df[online_df["station_id"] == "st_dock_1"].iloc[0]
    assert pd.isna(virt["capacity"])
    assert pd.isna(virt["occupancy_rate"])
    assert dock["capacity"] == pytest.approx(20.0)
    assert dock["occupancy_rate"] == pytest.approx(0.5)
