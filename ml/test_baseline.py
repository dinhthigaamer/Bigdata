"""Unit tests for ML-03: evaluation framework and Moving Average baseline."""
from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

from ml.baseline import MovingAverageBaseline, _make_synthetic_features, run_baseline_evaluation
from ml.evaluation import (
    compute_mae,
    compute_rmse,
    evaluate_horizons,
    evaluate_predictions,
    time_based_split,
)


def test_metrics_exact_values_and_nan_handling():
    y_true = np.array([10.0, 12.0, 14.0, np.nan])
    y_pred = np.array([11.0, 10.0, 14.0, 5.0])

    # Valid diffs: |10-11|=1, |12-10|=2, |14-14|=0 -> MAE = 1.0
    # Squared diffs: 1, 4, 0 -> mean = 5/3 -> RMSE = sqrt(5/3)
    assert math.isclose(compute_mae(y_true, y_pred), 1.0, rel_tol=1e-9)
    assert math.isclose(compute_rmse(y_true, y_pred), math.sqrt(5.0 / 3.0), rel_tol=1e-9)

    res = evaluate_predictions(y_true, y_pred)
    assert res["n_samples"] == 3
    assert math.isclose(res["mae"], 1.0, rel_tol=1e-9)
    assert math.isclose(res["rmse"], math.sqrt(5.0 / 3.0), rel_tol=1e-9)


def test_metrics_raise_on_all_nan():
    with pytest.raises(ValueError):
        compute_mae(np.array([np.nan]), np.array([1.0]))
    with pytest.raises(ValueError):
        compute_rmse(np.array([1.0]), np.array([np.nan]))


def test_time_based_split_chronological_and_no_leakage():
    df = _make_synthetic_features(n_steps=40, n_stations=3)
    train_df, val_df, test_df = time_based_split(df, train_ratio=0.7, val_ratio=0.15, test_ratio=0.15)

    assert len(train_df) + len(val_df) + len(test_df) == len(df)
    assert train_df["feature_ts"].max() < val_df["feature_ts"].min()
    assert val_df["feature_ts"].max() < test_df["feature_ts"].min()

    # No timestamp should appear in more than one split
    train_ts = set(train_df["feature_ts"])
    val_ts = set(val_df["feature_ts"])
    test_ts = set(test_df["feature_ts"])
    assert train_ts.isdisjoint(val_ts)
    assert val_ts.isdisjoint(test_ts)
    assert train_ts.isdisjoint(test_ts)


def test_moving_average_baseline_predicts_and_falls_back():
    df = pd.DataFrame(
        {
            "rolling_mean_30m_bikes": [8.5, np.nan, 12.0],
            "bikes_available": [9.0, 10.0, 13.0],
        }
    )
    model = MovingAverageBaseline()
    preds = model.predict(df, horizons=(15, 30, 60))

    assert set(preds.keys()) == {"label_bikes_15m", "label_bikes_30m", "label_bikes_60m"}
    expected = [8.5, 10.0, 12.0]
    for col, series in preds.items():
        assert list(series) == expected, f"Mismatch for {col}"


def test_run_baseline_evaluation_end_to_end():
    df = _make_synthetic_features(n_steps=100, n_stations=4)
    report = run_baseline_evaluation(df)

    assert report["model"] == "moving_average_baseline"
    assert sum(report["split_sizes"].values()) == len(df)

    for split_key in ("val_metrics", "test_metrics"):
        metrics = report[split_key]
        for h_key in ("15m", "30m", "60m", "overall"):
            assert h_key in metrics
            assert metrics[h_key]["mae"] >= 0.0
            assert metrics[h_key]["rmse"] >= metrics[h_key]["mae"]
            assert metrics[h_key]["n_samples"] > 0
