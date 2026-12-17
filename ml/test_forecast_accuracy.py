"""Unit tests cho ML-08: ml/forecast_accuracy.py và batch/dags/nightly_ml_retrain_dag.py."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from ml.forecast_accuracy import (
    ACCURACY_TABLE_COLUMNS,
    evaluate_forecast_accuracy,
    format_clickhouse_rows,
    main,
)


def test_evaluate_forecast_accuracy_wide_format() -> None:
    t0 = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
    forecasts = pd.DataFrame(
        [
            {
                "system_id": "nyc",
                "station_id": "s1",
                "forecast_ts": t0,
                "model_version": "v1",
                "pred_bikes_15m": 12.0,
                "pred_bikes_30m": 14.0,
                "pred_bikes_60m": 16.0,
            },
            {
                "system_id": "nyc",
                "station_id": "s1",
                "forecast_ts": t0,
                "model_version": "v2",
                "pred_bikes_15m": 10.0,
                "pred_bikes_30m": 11.0,
                "pred_bikes_60m": 12.0,
            },
        ]
    )
    actuals = pd.DataFrame(
        [
            {"system_id": "nyc", "station_id": "s1", "actual_ts": t0 + timedelta(minutes=15), "bikes_available": 10.0},
            {"system_id": "nyc", "station_id": "s1", "actual_ts": t0 + timedelta(minutes=30), "bikes_available": 11.0},
            {"system_id": "nyc", "station_id": "s1", "actual_ts": t0 + timedelta(minutes=60), "bikes_available": 12.0},
        ]
    )

    res = evaluate_forecast_accuracy(forecasts, actuals, eval_date="2026-12-16")
    assert list(res.columns) == list(ACCURACY_TABLE_COLUMNS)
    assert len(res) == 6

    v2_15 = res[(res["model_version"] == "v2") & (res["horizon_minutes"] == 15)].iloc[0]
    assert v2_15["mae"] == pytest.approx(0.0)
    assert v2_15["rmse"] == pytest.approx(0.0)
    assert v2_15["bias"] == pytest.approx(0.0)
    assert v2_15["n_samples"] == 1

    v1_15 = res[(res["model_version"] == "v1") & (res["horizon_minutes"] == 15)].iloc[0]
    assert v1_15["mae"] == pytest.approx(2.0)
    assert v1_15["bias"] == pytest.approx(2.0)


def test_evaluate_forecast_accuracy_long_format_and_tolerance() -> None:
    t0 = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
    forecasts = pd.DataFrame(
        [
            {
                "system_id": "nyc",
                "station_id": "s1",
                "forecast_ts": t0,
                "model_version": "v3",
                "horizon_minutes": 15,
                "predicted_bikes": 8.0,
            }
        ]
    )
    # Actual lệch 3 phút -> khớp trong tolerance=5
    actuals = pd.DataFrame(
        [
            {
                "system_id": "nyc",
                "station_id": "s1",
                "last_reported": t0 + timedelta(minutes=18),
                "num_bikes_available": 10.0,
            }
        ]
    )
    res = evaluate_forecast_accuracy(forecasts, actuals, tolerance_minutes=5)
    assert len(res) == 1
    assert res.iloc[0]["mae"] == pytest.approx(2.0)
    assert res.iloc[0]["bias"] == pytest.approx(-2.0)

    # Nếu tolerance=1 phút -> không khớp
    res_empty = evaluate_forecast_accuracy(forecasts, actuals, tolerance_minutes=1)
    assert res_empty.empty


def test_cli_synthetic_and_output_json(tmp_path: Path) -> None:
    out_file = tmp_path / "accuracy.json"
    main(["--synthetic", "--output", str(out_file)])
    assert out_file.exists()
    data = json.loads(out_file.read_text(encoding="utf-8"))
    assert len(data) == 6  # 2 versions (v1, v2) x 3 horizons (15, 30, 60)
    assert {"model_version", "horizon_minutes", "mae", "rmse", "bias", "n_samples"} <= set(data[0].keys())


def test_nightly_dag_importable() -> None:
    import batch.dags.nightly_ml_retrain_dag as dag_mod

    assert hasattr(dag_mod, "dag")
