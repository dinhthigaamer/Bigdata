"""ML-03: Evaluation framework for bike availability forecasting.

Provides:
- Time-based train/validation/test splitting without temporal leakage.
- Regression metrics: MAE and RMSE.
- Multi-horizon evaluation for 15m, 30m, and 60m forecast targets.
"""
from __future__ import annotations

import math
from typing import Iterable, Mapping

import numpy as np
import pandas as pd

DEFAULT_HORIZONS: tuple[int, ...] = (15, 30, 60)


def compute_mae(y_true: pd.Series | np.ndarray, y_pred: pd.Series | np.ndarray) -> float:
    """Compute Mean Absolute Error (MAE)."""
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    mask = ~(np.isnan(yt) | np.isnan(yp))
    if not np.any(mask):
        raise ValueError("No valid non-NaN samples to compute MAE.")
    return float(np.mean(np.abs(yt[mask] - yp[mask])))


def compute_rmse(y_true: pd.Series | np.ndarray, y_pred: pd.Series | np.ndarray) -> float:
    """Compute Root Mean Squared Error (RMSE)."""
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    mask = ~(np.isnan(yt) | np.isnan(yp))
    if not np.any(mask):
        raise ValueError("No valid non-NaN samples to compute RMSE.")
    return float(math.sqrt(np.mean((yt[mask] - yp[mask]) ** 2)))


def evaluate_predictions(
    y_true: pd.Series | np.ndarray,
    y_pred: pd.Series | np.ndarray,
) -> dict[str, float | int]:
    """Compute MAE, RMSE, and valid sample count for a single target."""
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    mask = ~(np.isnan(yt) | np.isnan(yp))
    n_samples = int(np.sum(mask))
    if n_samples == 0:
        raise ValueError("No valid non-NaN samples to evaluate.")
    diff = yt[mask] - yp[mask]
    return {
        "mae": float(np.mean(np.abs(diff))),
        "rmse": float(math.sqrt(np.mean(diff**2))),
        "n_samples": n_samples,
    }


def time_based_split(
    df: pd.DataFrame,
    ts_col: str = "feature_ts",
    train_ratio: float = 0.7,
    val_ratio: float = 0.15,
    test_ratio: float = 0.15,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Split DataFrame chronologically by unique timestamps.

    All rows sharing the same timestamp are kept in the same split to prevent
    cross-station temporal leakage.
    """
    if df.empty:
        raise ValueError("Cannot split an empty DataFrame.")
    if ts_col not in df.columns:
        raise ValueError(f"Timestamp column '{ts_col}' not found in DataFrame.")
    if min(train_ratio, val_ratio, test_ratio) < 0:
        raise ValueError("Split ratios must be non-negative.")
    if not math.isclose(train_ratio + val_ratio + test_ratio, 1.0, rel_tol=1e-6, abs_tol=1e-6):
        raise ValueError("train_ratio + val_ratio + test_ratio must equal 1.0.")

    unique_ts = np.sort(df[ts_col].dropna().unique())
    n_ts = len(unique_ts)
    if n_ts < 3:
        raise ValueError(f"Need at least 3 unique timestamps to split, got {n_ts}.")

    train_end_idx = max(1, int(n_ts * train_ratio))
    val_end_idx = max(train_end_idx + 1, int(n_ts * (train_ratio + val_ratio)))
    if val_end_idx >= n_ts:
        val_end_idx = n_ts - 1
        train_end_idx = min(train_end_idx, val_end_idx - 1)

    train_cutoff = unique_ts[train_end_idx - 1]
    val_cutoff = unique_ts[val_end_idx - 1]

    ts_series = df[ts_col]
    train_df = df[ts_series <= train_cutoff].sort_values(ts_col).reset_index(drop=True)
    val_df = df[(ts_series > train_cutoff) & (ts_series <= val_cutoff)].sort_values(ts_col).reset_index(drop=True)
    test_df = df[ts_series > val_cutoff].sort_values(ts_col).reset_index(drop=True)
    return train_df, val_df, test_df


def evaluate_horizons(
    df: pd.DataFrame,
    predictions: Mapping[str, pd.Series | np.ndarray],
    horizons: Iterable[int] = DEFAULT_HORIZONS,
) -> dict[str, dict[str, float | int]]:
    """Evaluate predictions across multiple forecast horizons (e.g. 15m, 30m, 60m)."""
    results: dict[str, dict[str, float | int]] = {}
    maes: list[float] = []
    rmses: list[float] = []
    total_samples = 0

    for h in horizons:
        label_col = f"label_bikes_{h}m"
        if label_col not in df.columns:
            raise ValueError(f"Target column '{label_col}' not found in DataFrame.")
        if label_col not in predictions:
            raise ValueError(f"Prediction for '{label_col}' not provided.")
        metrics = evaluate_predictions(df[label_col], predictions[label_col])
        results[f"{h}m"] = metrics
        maes.append(float(metrics["mae"]))
        rmses.append(float(metrics["rmse"]))
        total_samples += int(metrics["n_samples"])

    if maes:
        results["overall"] = {
            "mae": float(np.mean(maes)),
            "rmse": float(np.mean(rmses)),
            "n_samples": total_samples,
        }
    return results
