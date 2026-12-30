"""ML-05: LightGBM multi-horizon bike availability forecasting (15m, 30m, 60m).

Trains one LightGBM regressor per forecast horizon using causal features from
`feature_schema.json`, evaluates against `MovingAverageBaseline`, and produces
a comparison report with MAE, RMSE, and percentage improvement.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping

import lightgbm as lgb
import numpy as np
import pandas as pd 

from ml.baseline import MovingAverageBaseline
from ml.evaluation import DEFAULT_HORIZONS, evaluate_horizons, time_based_split

DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "feature_schema.json"


def load_feature_columns(schema_path: Path = DEFAULT_SCHEMA_PATH) -> list[str]:
    """Load ordered feature column names from feature_schema.json."""
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return [item["name"] for item in schema.get("features", [])]


def select_feature_columns(
    df: pd.DataFrame,
    candidate_cols: Iterable[str] | None = None,
) -> list[str]:
    """Return numeric feature columns present in `df`, excluding targets/identifiers."""
    if candidate_cols is None:
        candidate_cols = load_feature_columns()
    excluded_prefixes = ("label_",)
    excluded_cols = {"system_id", "station_id", "location_id", "event_date", "feature_ts"}
    selected: list[str] = []
    for col in candidate_cols:
        if col in excluded_cols or col.startswith(excluded_prefixes):
            continue
        if col in df.columns and pd.api.types.is_numeric_dtype(df[col]):
            selected.append(col)
    if not selected:
        raise ValueError("No valid numeric feature columns found in DataFrame.")
    return selected


class LightGBMForecaster:
    """Multi-horizon LightGBM forecaster for bike availability."""

    def __init__(
        self,
        horizons: Iterable[int] = DEFAULT_HORIZONS,
        feature_cols: list[str] | None = None,
        lgb_params: Mapping[str, Any] | None = None,
    ) -> None:
        self.horizons = tuple(horizons)
        self.feature_cols = feature_cols
        default_params: dict[str, Any] = {
            "objective": "regression",
            "n_estimators": 200,
            "learning_rate": 0.05,
            "num_leaves": 31,
            "random_state": 42,
            "n_jobs": -1,
            "verbose": -1,
        }
        if lgb_params:
            default_params.update(lgb_params)
        self.lgb_params = default_params
        self.models: dict[int, lgb.LGBMRegressor] = {}

    def fit(
        self,
        train_df: pd.DataFrame,
        val_df: pd.DataFrame | None = None,
    ) -> "LightGBMForecaster":
        """Train one LGBMRegressor per horizon."""
        if self.feature_cols is None:
            self.feature_cols = select_feature_columns(train_df)

        X_train = train_df[self.feature_cols].astype(float)

        for h in self.horizons:
            label_col = f"label_bikes_{h}m"
            if label_col not in train_df.columns:
                raise ValueError(f"Target column '{label_col}' not found in train_df.")

            y_train = train_df[label_col].astype(float)
            train_mask = ~y_train.isna()
            if not train_mask.any():
                raise ValueError(f"No non-NaN training samples for '{label_col}'.")

            model = lgb.LGBMRegressor(**self.lgb_params)

            fit_kwargs: dict[str, Any] = {}
            if val_df is not None and label_col in val_df.columns:
                y_val = val_df[label_col].astype(float)
                val_mask = ~y_val.isna()
                if val_mask.any():
                    fit_kwargs["eval_set"] = [
                        (val_df.loc[val_mask, self.feature_cols].astype(float), y_val[val_mask])
                    ]
                    fit_kwargs["callbacks"] = [lgb.early_stopping(stopping_rounds=20, verbose=False)]

            model.fit(X_train[train_mask], y_train[train_mask], **fit_kwargs)
            self.models[h] = model

        return self

    def predict(self, df: pd.DataFrame) -> dict[str, pd.Series]:
        """Predict `label_bikes_{h}m` for each configured horizon."""
        if not self.models or self.feature_cols is None:
            raise RuntimeError("Model must be fitted before calling predict().")

        X = df[self.feature_cols].astype(float)
        preds: dict[str, pd.Series] = {}
        for h in self.horizons:
            raw = self.models[h].predict(X)
            clipped = np.clip(raw, 0.0, None)
            if "capacity" in df.columns:
                cap = df["capacity"].to_numpy(dtype=float)
                valid_cap = (~np.isnan(cap)) & (cap > 0)
                clipped = np.where(valid_cap, np.minimum(clipped, cap), clipped)
            preds[f"label_bikes_{h}m"] = pd.Series(clipped, index=df.index, dtype=float)
        return preds


def compute_comparison_table(
    baseline_metrics: Mapping[str, Mapping[str, float | int]],
    model_metrics: Mapping[str, Mapping[str, float | int]],
) -> dict[str, dict[str, float]]:
    """Compute MAE/RMSE comparison and percentage improvement over baseline."""
    comparison: dict[str, dict[str, float]] = {}
    for key, base_vals in baseline_metrics.items():
        if key not in model_metrics:
            continue
        mod_vals = model_metrics[key]
        base_mae = float(base_vals["mae"])
        mod_mae = float(mod_vals["mae"])
        base_rmse = float(base_vals["rmse"])
        mod_rmse = float(mod_vals["rmse"])

        mae_imp = ((base_mae - mod_mae) / base_mae * 100.0) if base_mae > 0 else 0.0
        rmse_imp = ((base_rmse - mod_rmse) / base_rmse * 100.0) if base_rmse > 0 else 0.0

        comparison[key] = {
            "baseline_mae": base_mae,
            "model_mae": mod_mae,
            "mae_improvement_pct": float(mae_imp),
            "baseline_rmse": base_rmse,
            "model_rmse": mod_rmse,
            "rmse_improvement_pct": float(rmse_imp),
        }
    return comparison


def run_forecasting_experiment(
    df: pd.DataFrame,
    horizons: Iterable[int] = DEFAULT_HORIZONS,
    ts_col: str = "feature_ts",
    train_ratio: float = 0.7,
    val_ratio: float = 0.15,
    test_ratio: float = 0.15,
    lgb_params: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Run chronological split, train LightGBM, and compare against MovingAverageBaseline."""
    horizon_list = tuple(horizons)
    train_df, val_df, test_df = time_based_split(
        df,
        ts_col=ts_col,
        train_ratio=train_ratio,
        val_ratio=val_ratio,
        test_ratio=test_ratio,
    )

    baseline = MovingAverageBaseline()
    base_val_preds = baseline.predict(val_df, horizons=horizon_list)
    base_test_preds = baseline.predict(test_df, horizons=horizon_list)
    base_val_metrics = evaluate_horizons(val_df, base_val_preds, horizons=horizon_list)
    base_test_metrics = evaluate_horizons(test_df, base_test_preds, horizons=horizon_list)

    forecaster = LightGBMForecaster(horizons=horizon_list, lgb_params=lgb_params)
    forecaster.fit(train_df, val_df=val_df)
    lgb_val_preds = forecaster.predict(val_df)
    lgb_test_preds = forecaster.predict(test_df)
    lgb_val_metrics = evaluate_horizons(val_df, lgb_val_preds, horizons=horizon_list)
    lgb_test_metrics = evaluate_horizons(test_df, lgb_test_preds, horizons=horizon_list)

    return {
        "model": "lightgbm_forecaster",
        "baseline": "moving_average_baseline",
        "horizons_minutes": list(horizon_list),
        "feature_cols": forecaster.feature_cols,
        "split_sizes": {
            "train": int(len(train_df)),
            "val": int(len(val_df)),
            "test": int(len(test_df)),
        },
        "val_metrics": lgb_val_metrics,
        "test_metrics": lgb_test_metrics,
        "baseline_val_metrics": base_val_metrics,
        "baseline_test_metrics": base_test_metrics,
        "test_comparison": compute_comparison_table(base_test_metrics, lgb_test_metrics),
    }


def load_features_from_clickhouse(
    client: object | None = None,
    database: str | None = None,
    lookback_days: int = 7,
) -> pd.DataFrame:
    """Load station status, dim_station, and weather from ClickHouse and build training features."""
    from ml.features import build_features_batch

    db = database or os.getenv("CH_DATABASE") or os.getenv("CH_DB") or "bigdata"
    if client is None:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=os.getenv("CH_HOST", "localhost"),
            port=int(os.getenv("CH_PORT", "8123")),
            username=os.getenv("CH_USER", "bigdata"),
            password=os.getenv("CH_PASSWORD", "bigdata123"),
            database=db,
        )

    since = datetime.now(timezone.utc) - timedelta(days=max(1, int(lookback_days)))
    weather_since = since - timedelta(hours=6)

    status_sql = f"""
    SELECT
        system_id,
        station_id,
        coalesce(last_reported, event_ts) AS last_reported,
        num_bikes_available,
        num_docks_available,
        num_ebikes_available,
        num_bikes_disabled,
        num_docks_disabled,
        is_virtual
    FROM {db}.station_status_rt FINAL
    WHERE event_ts >= {{since:DateTime64(3, 'UTC')}}
    """
    st_res = client.query(status_sql, parameters={"since": since})
    status_df = pd.DataFrame(st_res.result_rows, columns=st_res.column_names)
    if status_df.empty:
        return pd.DataFrame()

    info_sql = f"""
    SELECT system_id, station_id, capacity, updated_at
    FROM {db}.dim_station FINAL
    """
    info_res = client.query(info_sql)
    info_df = pd.DataFrame(info_res.result_rows, columns=info_res.column_names)

    weather_sql = f"""
    SELECT
        location_id,
        time,
        data_type,
        fetch_time,
        temperature_2m,
        relative_humidity_2m,
        precipitation,
        wind_speed_10m,
        weather_code
    FROM {db}.weather_latest FINAL
    WHERE time >= {{since:DateTime('UTC')}}
    """
    w_res = client.query(weather_sql, parameters={"since": weather_since})
    weather_df = pd.DataFrame(w_res.result_rows, columns=w_res.column_names)

    return build_features_batch(status_df, info_df, weather_df, include_labels=True)


def _make_synthetic_dataset(n_steps: int = 240, n_stations: int = 5) -> pd.DataFrame:
    """Generate synthetic 5-minute feature data with temporal patterns for smoke testing."""
    rng = np.random.default_rng(42)
    timestamps = pd.date_range("2026-01-01T00:00:00Z", periods=n_steps, freq="5min")
    rows = []
    for s_idx in range(n_stations):
        station_id = f"st_{s_idx:03d}"
        capacity = 25.0
        base = 12.0 + 6.0 * np.sin(np.linspace(0, 8 * np.pi, n_steps) + s_idx)
        noise = rng.normal(0, 0.5, size=n_steps)
        bikes = np.clip(np.round(base + noise), 0, capacity)
        s_bikes = pd.Series(bikes)
        rolling_30m = s_bikes.rolling(window=6, min_periods=1).mean()
        lag_5m = s_bikes.shift(1).bfill()
        lag_15m = s_bikes.shift(3).bfill()
        lag_30m = s_bikes.shift(6).bfill()
        lag_60m = s_bikes.shift(12).bfill()

        for i, ts in enumerate(timestamps):
            rows.append(
                {
                    "system_id": "bluebikes",
                    "station_id": station_id,
                    "feature_ts": ts,
                    "bikes_available": float(bikes[i]),
                    "docks_available": float(capacity - bikes[i]),
                    "capacity": capacity,
                    "occupancy_rate": float(bikes[i] / capacity),
                    "lag_5m_bikes": float(lag_5m.iloc[i]),
                    "lag_15m_bikes": float(lag_15m.iloc[i]),
                    "lag_30m_bikes": float(lag_30m.iloc[i]),
                    "lag_60m_bikes": float(lag_60m.iloc[i]),
                    "delta_15m_bikes": float(bikes[i] - lag_15m.iloc[i]),
                    "delta_30m_bikes": float(bikes[i] - lag_30m.iloc[i]),
                    "rolling_mean_30m_bikes": float(rolling_30m.iloc[i]),
                    "hour_of_day": int(ts.hour),
                    "day_of_week": int(ts.day_of_week),
                    "is_weekend": int(ts.day_of_week >= 5),
                    "label_bikes_15m": float(bikes[i + 3]) if i + 3 < n_steps else np.nan,
                    "label_bikes_30m": float(bikes[i + 6]) if i + 6 < n_steps else np.nan,
                    "label_bikes_60m": float(bikes[i + 12]) if i + 12 < n_steps else np.nan,
                }
            )
    return pd.DataFrame(rows)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Train & evaluate LightGBM forecaster (ML-05)")
    parser.add_argument("--input", type=Path, help="Path to forecast_features parquet/csv file")
    parser.add_argument("--from-ch", action="store_true", help="Load raw history from ClickHouse and build features")
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=7,
        help="Lookback window in days when using --from-ch (default: 7).",
    )
    parser.add_argument("--output", type=Path, help="Optional path to save JSON comparison report")
    parser.add_argument("--synthetic", action="store_true", help="Run on synthetic 5-minute data")
    parser.add_argument(
        "--register",
        action="store_true",
        help="Register model via ml.registry (compare vs baseline & current models/latest).",
    )
    parser.add_argument(
        "--store-dir",
        type=Path,
        default=None,
        help="Local artifact store directory for --register (overrides S3).",
    )
    parser.add_argument(
        "--write-ch",
        action="store_true",
        help="Write model evaluation metrics to ClickHouse bigdata.model_metrics.",
    )
    parser.add_argument(
        "--run-id",
        type=str,
        default="",
        help="Optional run identifier recorded in registry and ClickHouse.",
    )
    args = parser.parse_args(argv)

    if args.synthetic:
        df = _make_synthetic_dataset()
    elif args.from_ch:
        df = load_features_from_clickhouse(lookback_days=args.lookback_days)
        if df.empty:
            print("No station status rows found in ClickHouse; skipping model retraining.")
            return
        train_df, val_df, test_df = time_based_split(df)
        missing_horizons = [
            h
            for h in DEFAULT_HORIZONS
            if f"label_bikes_{h}m" not in train_df.columns
            or not train_df[f"label_bikes_{h}m"].notna().any()
            or not val_df[f"label_bikes_{h}m"].notna().any()
            or not test_df[f"label_bikes_{h}m"].notna().any()
        ]
        if missing_horizons:
            print(
                f"ClickHouse features loaded ({len(df)} rows across "
                f"{df['feature_ts'].nunique()} 5m buckets), but insufficient labeled "
                f"history for horizons {missing_horizons} "
                f"(train={len(train_df)}, val={len(val_df)}, test={len(test_df)}); "
                f"skipping retraining (NOT falling back to synthetic)."
            )
            return
    elif args.input is None:
        parser.error("One of --input, --from-ch, or --synthetic is required.")
        return
    elif args.input.suffix == ".parquet":
        df = pd.read_parquet(args.input)
    else:
        df = pd.read_csv(args.input)
        df["feature_ts"] = pd.to_datetime(df["feature_ts"], utc=True)

    report = run_forecasting_experiment(df)

    if args.register:
        from ml.registry import (
            LocalArtifactStore,
            S3ArtifactStore,
            load_model_bundle,
            log_metrics_to_clickhouse,
            register_model,
            to_model_metrics_rows,
        )

        store = LocalArtifactStore(args.store_dir) if args.store_dir else S3ArtifactStore()
        train_df, val_df, test_df = time_based_split(df)
        forecaster = LightGBMForecaster(horizons=report["horizons_minutes"])
        forecaster.fit(train_df, val_df=val_df)

        champion_metrics = None
        try:
            champion_model, _champ_meta, _champ_schema = load_model_bundle(store, "models/latest")
            champ_preds = champion_model.predict(test_df)
            champion_metrics = evaluate_horizons(
                test_df, champ_preds, horizons=report["horizons_minutes"]
            )
        except Exception:
            champion_metrics = None

        reg = register_model(
            forecaster,
            report["test_comparison"],
            store,
            run_id=args.run_id,
            champion_metrics=champion_metrics,
        )
        report["registry"] = {
            "version": reg.version,
            "promoted_to_latest": reg.promoted_to_latest,
            "beats_baseline": reg.metrics_payload["beats_baseline"],
            "beats_champion": reg.metrics_payload["beats_champion"],
            "local_weights_path": reg.local_weights_path,
        }
        if args.write_ch:
            metric_rows = to_model_metrics_rows(
                report["test_comparison"],
                model_version=reg.version,
                run_id=args.run_id,
            )
            log_metrics_to_clickhouse(metric_rows)

    formatted = json.dumps(report, indent=2)
    print(formatted)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(formatted, encoding="utf-8")


if __name__ == "__main__":
    main()
