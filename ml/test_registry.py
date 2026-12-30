"""Unit tests for ML-06 model registry and ClickHouse metrics logging."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from ml.forecasting import LightGBMForecaster, run_forecasting_experiment
from ml.registry import (
    LocalArtifactStore,
    is_better_than_baseline,
    is_better_than_champion,
    load_model_bundle,
    log_metrics_to_clickhouse,
    next_version,
    register_model,
    to_model_metrics_rows,
)
from ml.test_forecasting import _make_synthetic_dataset


class _FakeClickHouseWriter:
    def __init__(self) -> None:
        self.written: list[dict] = []

    def write_metrics(self, rows) -> int:
        batch = list(rows)
        self.written.extend(batch)
        return len(batch)


def test_next_version_increments(tmp_path: Path) -> None:
    store = LocalArtifactStore(tmp_path)
    assert next_version(store) == "v1"
    store.put_bytes("models/v1/metrics.json", b"{}")
    assert next_version(store) == "v2"
    store.put_bytes("models/v10/metrics.json", b"{}")
    assert next_version(store) == "v11"


def test_is_better_than_baseline() -> None:
    good = [{"horizon_min": 15, "mae_improvement_pct": 12.5}]
    bad = [{"horizon_min": 15, "mae_improvement_pct": -3.0}]
    assert is_better_than_baseline(good) is True
    assert is_better_than_baseline(bad) is False
    assert is_better_than_baseline([]) is False


def test_register_model_promotes_when_better_and_loads_bundle(tmp_path: Path) -> None:
    df = _make_synthetic_dataset(n_steps=120)
    result = run_forecasting_experiment(df)
    forecaster = LightGBMForecaster().fit(df)
    store = LocalArtifactStore(tmp_path)

    reg = register_model(
        forecaster,
        result["test_comparison"],
        store,
        run_id="run-001",
        local_weights_path=tmp_path / "external" / "model.pkl",
    )

    assert reg.version == "v1"
    assert reg.promoted_to_latest is True
    assert (tmp_path / "external" / "model.pkl").exists()
    assert reg.local_weights_path == str(tmp_path / "external" / "model.pkl")
    assert (tmp_path / "models/v1/model.pkl").exists()
    assert (tmp_path / "models/v1/metrics.json").exists()
    assert (tmp_path / "models/v1/feature_schema.json").exists()
    assert (tmp_path / "models/latest/model.pkl").exists()
    latest_ptr = json.loads((tmp_path / "models/latest/latest.json").read_text())
    assert latest_ptr["version"] == "v1"

    forecaster, metrics, schema = load_model_bundle(store, "models/latest")
    assert metrics["model_version"] == "v1"
    assert "features" in schema
    preds = forecaster.predict(df.tail(5))
    assert set(preds.keys()) == {"label_bikes_15m", "label_bikes_30m", "label_bikes_60m"}


def test_register_model_skips_latest_when_worse_than_baseline(tmp_path: Path) -> None:
    df = _make_synthetic_dataset(n_steps=120)
    forecaster = LightGBMForecaster().fit(df)
    store = LocalArtifactStore(tmp_path)

    worse_comparison = [
        {
            "horizon_min": 15,
            "baseline_mae": 1.0,
            "model_mae": 2.0,
            "mae_improvement_pct": -100.0,
            "baseline_rmse": 1.2,
            "model_rmse": 2.4,
            "rmse_improvement_pct": -100.0,
        }
    ]

    reg = register_model(
        forecaster,
        worse_comparison,
        store,
        run_id="run-002",
        local_weights_path=tmp_path / "external_worse" / "model.pkl",
    )

    assert reg.version == "v1"
    assert reg.promoted_to_latest is False
    assert (tmp_path / "external_worse" / "model.pkl").exists()
    assert (tmp_path / "models/v1/model.pkl").exists()
    assert not (tmp_path / "models/latest/model.pkl").exists()


def test_to_model_metrics_rows_and_clickhouse_logging() -> None:
    ts = datetime(2026, 12, 17, 0, 0, tzinfo=timezone.utc)
    comparison = [
        {
            "horizon_min": 15,
            "baseline_mae": 2.5,
            "model_mae": 1.5,
            "mae_improvement_pct": 40.0,
            "baseline_rmse": 3.0,
            "model_rmse": 2.0,
            "rmse_improvement_pct": 33.3,
        }
    ]
    rows = to_model_metrics_rows(
        comparison,
        model_version="v3",
        system_id="citibike",
        run_id="run-003",
        evaluated_at=ts,
    )
    assert len(rows) == 6
    required_keys = {
        "model_name",
        "model_version",
        "system_id",
        "metric_name",
        "metric_value",
        "scope",
        "horizon_min",
        "run_id",
        "evaluated_at",
    }
    assert all(required_keys.issubset(r.keys()) for r in rows)

    writer = _FakeClickHouseWriter()
    written = log_metrics_to_clickhouse(rows, writer=writer)
    assert written == 6
    assert len(writer.written) == 6


def test_champion_comparison_controls_promotion(tmp_path: Path) -> None:
    df = _make_synthetic_dataset(n_steps=120)
    forecaster = LightGBMForecaster().fit(df)
    store = LocalArtifactStore(tmp_path)

    cmp_v1 = [
        {
            "horizon_min": 15,
            "baseline_mae": 2.0,
            "model_mae": 1.0,
            "mae_improvement_pct": 50.0,
            "baseline_rmse": 2.5,
            "model_rmse": 1.2,
            "rmse_improvement_pct": 52.0,
        }
    ]
    reg1 = register_model(
        forecaster, cmp_v1, store, run_id="run-v1", local_weights_path=tmp_path / "w1.pkl"
    )
    assert reg1.promoted_to_latest is True

    # Challenger beats baseline (1.5 < 2.0) but is WORSE than champion (1.5 > 1.0)
    cmp_v2_worse = [
        {
            "horizon_min": 15,
            "baseline_mae": 2.0,
            "model_mae": 1.5,
            "mae_improvement_pct": 25.0,
            "baseline_rmse": 2.5,
            "model_rmse": 1.8,
            "rmse_improvement_pct": 28.0,
        }
    ]
    champion_metrics = {"15m": {"mae": 1.0, "rmse": 1.2}}
    assert is_better_than_champion(cmp_v2_worse, champion_metrics) is False

    reg2 = register_model(
        forecaster,
        cmp_v2_worse,
        store,
        run_id="run-v2",
        local_weights_path=tmp_path / "w2.pkl",
        champion_metrics=champion_metrics,
    )
    assert reg2.version == "v2"
    assert reg2.promoted_to_latest is False
    assert reg2.metrics_payload["beats_baseline"] is True
    assert reg2.metrics_payload["beats_champion"] is False
    latest_ptr = json.loads((tmp_path / "models/latest/latest.json").read_text())
    assert latest_ptr["version"] == "v1"

    # Challenger beats both baseline and champion (0.8 < 1.0)
    cmp_v3_better = [
        {
            "horizon_min": 15,
            "baseline_mae": 2.0,
            "model_mae": 0.8,
            "mae_improvement_pct": 60.0,
            "baseline_rmse": 2.5,
            "model_rmse": 1.0,
            "rmse_improvement_pct": 60.0,
        }
    ]
    assert is_better_than_champion(cmp_v3_better, champion_metrics) is True
    reg3 = register_model(
        forecaster,
        cmp_v3_better,
        store,
        run_id="run-v3",
        local_weights_path=tmp_path / "w3.pkl",
        champion_metrics=champion_metrics,
    )
    assert reg3.version == "v3"
    assert reg3.promoted_to_latest is True
    latest_ptr = json.loads((tmp_path / "models/latest/latest.json").read_text())
    assert latest_ptr["version"] == "v3"


def test_load_model_bundle_handles_main_module_pickle(tmp_path: Path) -> None:
    import pickle

    df = _make_synthetic_dataset(n_steps=120)
    forecaster = LightGBMForecaster().fit(df)
    store = LocalArtifactStore(tmp_path)

    raw = pickle.dumps(forecaster, protocol=2).replace(b"cml.forecasting\n", b"c__main__\n", 1)
    store.put_bytes("models/latest/model.pkl", raw)
    store.put_bytes("models/latest/metrics.json", json.dumps({"model_version": "v4"}).encode("utf-8"))
    store.put_bytes("models/latest/feature_schema.json", json.dumps({"features": []}).encode("utf-8"))

    loaded, metrics, schema = load_model_bundle(store, prefix="models/latest")
    assert isinstance(loaded, LightGBMForecaster)
    assert metrics["model_version"] == "v4"
    assert schema == {"features": []}
    preds = loaded.predict(df.tail(5))
    assert len(preds["label_bikes_15m"]) == 5
