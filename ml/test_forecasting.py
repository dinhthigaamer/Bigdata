"""Unit tests for ML-05 LightGBM multi-horizon forecasting."""
from __future__ import annotations

import numpy as np
import pytest

from ml.forecasting import (
    LightGBMForecaster,
    _make_synthetic_dataset,
    compute_comparison_table,
    load_features_from_clickhouse,
    run_forecasting_experiment,
)


def test_lightgbm_forecaster_fit_predict_bounds() -> None:
    df = _make_synthetic_dataset(n_steps=150, n_stations=3)
    forecaster = LightGBMForecaster(lgb_params={"n_estimators": 30, "verbose": -1})
    forecaster.fit(df.iloc[:300], val_df=df.iloc[300:360])
    preds = forecaster.predict(df.iloc[360:])

    assert set(preds.keys()) == {"label_bikes_15m", "label_bikes_30m", "label_bikes_60m"}
    for series in preds.values():
        assert len(series) == len(df.iloc[360:])
        assert (series >= 0.0).all()
        assert (series <= 25.0).all()


def test_lightgbm_forecaster_predict_before_fit_raises() -> None:
    df = _make_synthetic_dataset(n_steps=60, n_stations=2)
    forecaster = LightGBMForecaster()
    with pytest.raises(RuntimeError, match="fitted"):
        forecaster.predict(df)


def test_compute_comparison_table() -> None:
    baseline = {
        "15m": {"mae": 2.0, "rmse": 4.0, "n_samples": 100},
        "overall": {"mae": 2.0, "rmse": 4.0, "n_samples": 100},
    }
    model = {
        "15m": {"mae": 1.5, "rmse": 3.0, "n_samples": 100},
        "overall": {"mae": 1.5, "rmse": 3.0, "n_samples": 100},
    }
    comp = compute_comparison_table(baseline, model)
    assert comp["15m"]["mae_improvement_pct"] == pytest.approx(25.0)
    assert comp["15m"]["rmse_improvement_pct"] == pytest.approx(25.0)


def test_run_forecasting_experiment_beats_baseline_on_synthetic() -> None:
    df = _make_synthetic_dataset(n_steps=240, n_stations=4)
    report = run_forecasting_experiment(
        df,
        lgb_params={"n_estimators": 80, "learning_rate": 0.08, "verbose": -1},
    )
    assert report["model"] == "lightgbm_forecaster"
    assert set(report["test_comparison"].keys()) == {"15m", "30m", "60m", "overall"}
    assert report["test_comparison"]["overall"]["mae_improvement_pct"] > 0.0
    assert report["test_comparison"]["overall"]["rmse_improvement_pct"] > 0.0


def test_load_features_from_clickhouse_queries_batch_table() -> None:
    from datetime import date, datetime, timezone

    queries: list[str] = []

    class _FakeResult:
        def __init__(self, rows, cols) -> None:
            self.result_rows = rows
            self.column_names = cols

    class _FakeClient:
        def query(self, sql: str, parameters=None):
            queries.append(sql)
            cols = [
                "system_id", "station_id", "location_id", "event_date", "feature_ts",
                "bikes_available", "docks_available", "ebikes_available", "capacity", "occupancy_rate",
                "lag_5m_bikes", "lag_15m_bikes", "lag_30m_bikes", "lag_60m_bikes",
                "delta_15m_bikes", "delta_30m_bikes", "rolling_mean_30m_bikes",
                "hour_utc", "minute_utc", "day_of_week", "is_weekend", "sin_hour", "cos_hour",
                "temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m", "weather_code",
                "label_bikes_15m", "label_bikes_30m", "label_bikes_60m",
            ]
            row = [
                "lyft_nyc", "st-1", "nyc", date(2026, 11, 10), datetime(2026, 11, 10, 12, 0, tzinfo=timezone.utc),
                10.0, 5.0, 2.0, 15.0, 0.666,
                9.0, 8.0, 7.0, 6.0,
                2.0, 3.0, 8.5,
                12, 0, 1, 0, 0.0, -1.0,
                16.0, 50.0, 0.0, 3.0, 1.0,
                11.0, 12.0, 13.0,
            ]
            return _FakeResult([row], cols)

    df = load_features_from_clickhouse(client=_FakeClient(), database="bigdata", lookback_days=7)
    assert len(queries) == 1
    assert "bigdata.forecast_features_batch FINAL" in queries[0]
    assert "station_status_rt" not in queries[0]
    assert len(df) == 1
    assert df["event_date"].iloc[0] == "2026-11-10"
    assert str(df["feature_ts"].dtype) == "datetime64[us, UTC]" or "UTC" in str(df["feature_ts"].dtype)
