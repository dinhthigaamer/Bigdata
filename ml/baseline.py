"""ML-03: Moving Average baseline for bike availability forecasting.

Predicts future bikes_available at horizons (15m, 30m, 60m) using the causal
rolling mean (`rolling_mean_30m_bikes` by default, falling back to `bikes_available`).
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd

from ml.evaluation import DEFAULT_HORIZONS, evaluate_horizons, time_based_split


class MovingAverageBaseline:
    """Causal Moving Average baseline forecaster."""

    def __init__(
        self,
        ma_col: str = "rolling_mean_30m_bikes",
        fallback_col: str = "bikes_available",
    ) -> None:
        self.ma_col = ma_col
        self.fallback_col = fallback_col

    def predict_single(self, df: pd.DataFrame) -> pd.Series:
        """Return a 1-D prediction Series aligned with `df.index`."""
        if self.ma_col in df.columns:
            pred = df[self.ma_col].astype(float)
            if self.fallback_col in df.columns:
                pred = pred.fillna(df[self.fallback_col].astype(float))
            return pred
        if self.fallback_col in df.columns:
            return df[self.fallback_col].astype(float)
        raise ValueError(
            f"Neither '{self.ma_col}' nor '{self.fallback_col}' found in DataFrame."
        )

    def predict(
        self,
        df: pd.DataFrame,
        horizons: Iterable[int] = DEFAULT_HORIZONS,
    ) -> dict[str, pd.Series]:
        """Predict `label_bikes_{h}m` for each requested horizon."""
        base_pred = self.predict_single(df)
        return {f"label_bikes_{h}m": base_pred for h in horizons}


def run_baseline_evaluation(
    df: pd.DataFrame,
    horizons: Iterable[int] = DEFAULT_HORIZONS,
    ts_col: str = "feature_ts",
    train_ratio: float = 0.7,
    val_ratio: float = 0.15,
    test_ratio: float = 0.15,
    ma_col: str = "rolling_mean_30m_bikes",
) -> dict:
    """Split data chronologically and evaluate MovingAverageBaseline on val and test."""
    horizon_list = tuple(horizons)
    train_df, val_df, test_df = time_based_split(
        df,
        ts_col=ts_col,
        train_ratio=train_ratio,
        val_ratio=val_ratio,
        test_ratio=test_ratio,
    )
    model = MovingAverageBaseline(ma_col=ma_col)
    val_preds = model.predict(val_df, horizons=horizon_list)
    test_preds = model.predict(test_df, horizons=horizon_list)

    return {
        "model": "moving_average_baseline",
        "ma_col": ma_col,
        "horizons_minutes": list(horizon_list),
        "split_sizes": {
            "train": int(len(train_df)),
            "val": int(len(val_df)),
            "test": int(len(test_df)),
        },
        "val_metrics": evaluate_horizons(val_df, val_preds, horizons=horizon_list),
        "test_metrics": evaluate_horizons(test_df, test_preds, horizons=horizon_list),
    }


def _make_synthetic_features(n_steps: int = 120, n_stations: int = 5) -> pd.DataFrame:
    """Generate synthetic 5-minute feature data for smoke testing."""
    rng = np.random.default_rng(42)
    timestamps = pd.date_range("2026-01-01T00:00:00Z", periods=n_steps, freq="5min")
    rows = []
    for s_idx in range(n_stations):
        station_id = f"st_{s_idx:03d}"
        base = 10.0 + 5.0 * np.sin(np.linspace(0, 4 * np.pi, n_steps) + s_idx)
        noise = rng.normal(0, 0.8, size=n_steps)
        bikes = np.clip(np.round(base + noise), 0, 25)
        s_bikes = pd.Series(bikes)
        rolling_30m = s_bikes.rolling(window=6, min_periods=1).mean()
        for i, ts in enumerate(timestamps):
            rows.append(
                {
                    "system_id": "bluebikes",
                    "station_id": station_id,
                    "feature_ts": ts,
                    "bikes_available": float(bikes[i]),
                    "rolling_mean_30m_bikes": float(rolling_30m.iloc[i]),
                    "label_bikes_15m": float(bikes[i + 3]) if i + 3 < n_steps else np.nan,
                    "label_bikes_30m": float(bikes[i + 6]) if i + 6 < n_steps else np.nan,
                    "label_bikes_60m": float(bikes[i + 12]) if i + 12 < n_steps else np.nan,
                }
            )
    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate Moving Average Baseline (ML-03)")
    parser.add_argument("--input", type=Path, help="Path to forecast_features parquet/csv file")
    parser.add_argument("--output", type=Path, help="Optional path to save JSON metrics report")
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Run on synthetic 5-minute data (smoke test)",
    )
    args = parser.parse_args()

    if args.synthetic or args.input is None:
        df = _make_synthetic_features()
    elif args.input.suffix == ".parquet":
        df = pd.read_parquet(args.input)
    else:
        df = pd.read_csv(args.input)
        df["feature_ts"] = pd.to_datetime(df["feature_ts"], utc=True)

    report = run_baseline_evaluation(df)
    formatted = json.dumps(report, indent=2)
    print(formatted)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(formatted, encoding="utf-8")


if __name__ == "__main__":
    main()
