"""Unit tests for ML-05 LightGBM multi-horizon forecasting."""
from __future__ import annotations

import numpy as np
import pytest

from ml.forecasting import (
    LightGBMForecaster,
    _make_synthetic_dataset,
    compute_comparison_table,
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
