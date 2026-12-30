"""ML-06: Model registry, S3/local artifact storage, and ClickHouse metrics logging.

Registers trained forecasting models under `models/vN/` with `model.pkl`,
`metrics.json`, and `feature_schema.json`; promotes to `models/latest/` when
the model beats the baseline; and formats/writes evaluation rows to
`bigdata.model_metrics` in ClickHouse.
"""
from __future__ import annotations

import copy
import io
import json
import os
import pickle
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Protocol, Sequence

from ml.forecasting import DEFAULT_SCHEMA_PATH, LightGBMForecaster

DEFAULT_LOCAL_WEIGHTS_PATH = Path(__file__).resolve().parent / "artifacts" / "model.pkl"
_VERSION_RE = re.compile(r"^v(\d+)$")


class _ForecasterUnpickler(pickle.Unpickler):
    """Maps legacy `__main__.LightGBMForecaster` pickles to `ml.forecasting.LightGBMForecaster`."""

    def find_class(self, module: str, name: str) -> Any:
        if module == "__main__" and name == "LightGBMForecaster":
            return LightGBMForecaster
        return super().find_class(module, name)


def _normalize_forecaster_for_pickle(forecaster: LightGBMForecaster) -> LightGBMForecaster:
    """Ensure models trained via `python -m ml.forecasting` pickle under `ml.forecasting`."""
    cls = forecaster.__class__
    if cls.__module__ == "__main__" and cls.__name__ == "LightGBMForecaster":
        normalized = copy.copy(forecaster)
        normalized.__class__ = LightGBMForecaster
        return normalized
    return forecaster


class ArtifactStore(Protocol):
    """Minimal storage interface for versioned model artifacts."""

    def list_versions(self) -> list[str]: ...
    def put_bytes(self, key: str, data: bytes) -> None: ...
    def get_bytes(self, key: str) -> bytes: ...


class LocalArtifactStore:
    """Filesystem-backed artifact store (for local dev and unit tests)."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def list_versions(self) -> list[str]:
        models_dir = self.root / "models"
        if not models_dir.exists():
            return []
        versions: list[str] = []
        for entry in models_dir.iterdir():
            if entry.is_dir() and _VERSION_RE.match(entry.name):
                versions.append(entry.name)
        return sorted(versions, key=lambda v: int(v[1:]))

    def put_bytes(self, key: str, data: bytes) -> None:
        target = self.root / key.lstrip("/")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    def get_bytes(self, key: str) -> bytes:
        target = self.root / key.lstrip("/")
        return target.read_bytes()


class S3ArtifactStore:
    """S3/MinIO/SeaweedFS-backed artifact store using boto3."""

    def __init__(
        self,
        bucket: str | None = None,
        endpoint_url: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        region: str | None = None,
    ) -> None:
        import boto3
        from botocore.config import Config

        self.bucket = bucket or os.getenv("S3_MODELS_BUCKET", "models")
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint_url or os.getenv("S3_ENDPOINT", "http://localhost:8333"),
            aws_access_key_id=access_key or os.getenv("S3_ACCESS_KEY", "minioadmin"),
            aws_secret_access_key=secret_key or os.getenv("S3_SECRET_KEY", "minioadmin123"),
            region_name=region or os.getenv("S3_REGION", "us-east-1"),
            config=Config(s3={"addressing_style": "path"}),
        )

    def ensure_bucket(self) -> None:
        existing = [b["Name"] for b in self.client.list_buckets().get("Buckets", [])]
        if self.bucket not in existing:
            self.client.create_bucket(Bucket=self.bucket)

    def list_versions(self) -> list[str]:
        paginator = self.client.get_paginator("list_objects_v2")
        versions: set[str] = set()
        for page in paginator.paginate(Bucket=self.bucket, Prefix="models/", Delimiter="/"):
            for prefix in page.get("CommonPrefixes", []):
                name = prefix["Prefix"].rstrip("/").split("/")[-1]
                if _VERSION_RE.match(name):
                    versions.add(name)
        return sorted(versions, key=lambda v: int(v[1:]))

    def put_bytes(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key.lstrip("/"), Body=data)

    def get_bytes(self, key: str) -> bytes:
        resp = self.client.get_object(Bucket=self.bucket, Key=key.lstrip("/"))
        return resp["Body"].read()


def next_version(store: ArtifactStore) -> str:
    """Return the next sequential model version string (e.g. 'v1', 'v2')."""
    versions = store.list_versions()
    if not versions:
        return "v1"
    max_num = max(int(v[1:]) for v in versions)
    return f"v{max_num + 1}"


def _iter_comparison_entries(
    comparison: Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]],
) -> list[tuple[int, Mapping[str, Any]]]:
    """Normalize list or dict comparison output into `(horizon_min, metrics)` pairs."""
    if isinstance(comparison, Mapping):
        items: list[tuple[int, Mapping[str, Any]]] = []
        for key, entry in comparison.items():
            if key == "overall":
                continue
            horizon = int(entry.get("horizon_min", str(key).rstrip("m")))
            items.append((horizon, entry))
        return items
    return [(int(entry["horizon_min"]), entry) for entry in comparison]


def is_better_than_baseline(
    comparison: Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]],
    metric: str = "mae_improvement_pct",
) -> bool:
    """Return True if average improvement across all horizons is strictly positive."""
    if not comparison:
        return False
    if isinstance(comparison, Mapping) and "overall" in comparison:
        overall = comparison["overall"]
        if metric in overall:
            return float(overall[metric]) > 0.0
    entries = [entry for _, entry in _iter_comparison_entries(comparison)]
    improvements = [float(row[metric]) for row in entries if metric in row]
    if not improvements:
        return False
    return (sum(improvements) / len(improvements)) > 0.0


def _mean_metric(
    entries: Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]],
    key: str,
) -> float | None:
    if isinstance(entries, Mapping) and "overall" in entries and key in entries["overall"]:
        return float(entries["overall"][key])
    vals = [float(row[key]) for _, row in _iter_comparison_entries(entries) if key in row]
    if not vals:
        return None
    return sum(vals) / len(vals)


def is_better_than_champion(
    candidate_comparison: Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]],
    champion_metrics: Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]] | None,
    *,
    candidate_key: str = "model_mae",
    champion_key: str = "mae",
) -> bool:
    """Return True if candidate mean error is strictly lower than current `models/latest`."""
    if not champion_metrics:
        return True
    cand_val = _mean_metric(candidate_comparison, candidate_key)
    champ_val = _mean_metric(champion_metrics, champion_key)
    if champ_val is None:
        return True
    if cand_val is None:
        return False
    return cand_val < champ_val


@dataclass(frozen=True)
class RegistrationResult:
    """Summary of a model registration run."""

    version: str
    promoted_to_latest: bool
    version_prefix: str
    latest_prefix: str | None
    metrics_payload: dict[str, Any]
    local_weights_path: str


def register_model(
    forecaster: LightGBMForecaster,
    comparison: Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]],
    store: ArtifactStore,
    *,
    model_name: str = "lightgbm_forecaster",
    run_id: str = "",
    schema_path: Path = DEFAULT_SCHEMA_PATH,
    version: str | None = None,
    evaluated_at: datetime | None = None,
    local_weights_path: str | Path = DEFAULT_LOCAL_WEIGHTS_PATH,
    champion_metrics: Mapping[str, Mapping[str, Any]] | Sequence[Mapping[str, Any]] | None = None,
) -> RegistrationResult:
    """Serialize model, metrics, and schema to `models/vN/` and promote if better.

    Always writes the serialized model weights to `local_weights_path` so that
    model weights remain available locally without depending on S3 storage.
    Promotes to `models/latest/` only when the candidate beats the baseline and
    (if provided) strictly beats the current champion model's MAE.
    """
    ver = version or next_version(store)
    ts = evaluated_at or datetime.now(timezone.utc)
    beats_baseline = is_better_than_baseline(comparison)
    beats_champion = is_better_than_champion(comparison, champion_metrics)
    should_promote = beats_baseline and beats_champion

    metrics_payload: dict[str, Any] = {
        "model_name": model_name,
        "model_version": ver,
        "run_id": run_id,
        "evaluated_at": ts.isoformat(),
        "beats_baseline": beats_baseline,
        "beats_champion": beats_champion,
        "comparison": dict(comparison) if isinstance(comparison, Mapping) else list(comparison),
    }
    if champion_metrics is not None:
        metrics_payload["champion_metrics"] = (
            dict(champion_metrics) if isinstance(champion_metrics, Mapping) else list(champion_metrics)
        )

    model_bytes = pickle.dumps(_normalize_forecaster_for_pickle(forecaster))
    metrics_bytes = json.dumps(metrics_payload, indent=2).encode("utf-8")
    schema_bytes = Path(schema_path).read_bytes()

    weights_file = Path(local_weights_path)
    weights_file.parent.mkdir(parents=True, exist_ok=True)
    weights_file.write_bytes(model_bytes)

    ver_prefix = f"models/{ver}"
    store.put_bytes(f"{ver_prefix}/model.pkl", model_bytes)
    store.put_bytes(f"{ver_prefix}/metrics.json", metrics_bytes)
    store.put_bytes(f"{ver_prefix}/feature_schema.json", schema_bytes)

    latest_prefix: str | None = None
    if should_promote:
        latest_prefix = "models/latest"
        store.put_bytes(f"{latest_prefix}/model.pkl", model_bytes)
        store.put_bytes(f"{latest_prefix}/metrics.json", metrics_bytes)
        store.put_bytes(f"{latest_prefix}/feature_schema.json", schema_bytes)
        pointer = json.dumps(
            {"version": ver, "updated_at": ts.isoformat(), "run_id": run_id},
            indent=2,
        ).encode("utf-8")
        store.put_bytes(f"{latest_prefix}/latest.json", pointer)

    return RegistrationResult(
        version=ver,
        promoted_to_latest=should_promote,
        version_prefix=ver_prefix,
        latest_prefix=latest_prefix,
        metrics_payload=metrics_payload,
        local_weights_path=str(weights_file),
    )


def load_model_bundle(
    store: ArtifactStore,
    prefix: str = "models/latest",
) -> tuple[LightGBMForecaster, dict[str, Any], dict[str, Any]]:
    """Load `(forecaster, metrics, feature_schema)` from an artifact store prefix."""
    clean = prefix.strip("/")
    forecaster = _ForecasterUnpickler(io.BytesIO(store.get_bytes(f"{clean}/model.pkl"))).load()
    metrics = json.loads(store.get_bytes(f"{clean}/metrics.json").decode("utf-8"))
    schema = json.loads(store.get_bytes(f"{clean}/feature_schema.json").decode("utf-8"))
    return forecaster, metrics, schema


def to_model_metrics_rows(
    comparison: Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]],
    *,
    model_name: str = "lightgbm_forecaster",
    baseline_name: str = "moving_average_baseline",
    model_version: str = "v1",
    system_id: str = "",
    scope: str = "global",
    run_id: str = "",
    evaluated_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """Convert comparison table rows into `bigdata.model_metrics` ClickHouse rows."""
    ts = evaluated_at or datetime.now(timezone.utc)
    rows: list[dict[str, Any]] = []

    for horizon, entry in _iter_comparison_entries(comparison):
        for m_name, key in (("mae", "model_mae"), ("rmse", "model_rmse")):
            if key in entry:
                rows.append(
                    {
                        "model_name": model_name,
                        "model_version": model_version,
                        "system_id": system_id,
                        "metric_name": m_name,
                        "metric_value": float(entry[key]),
                        "scope": scope,
                        "horizon_min": horizon,
                        "run_id": run_id,
                        "evaluated_at": ts,
                    }
                )
        for m_name, key in (("mae", "baseline_mae"), ("rmse", "baseline_rmse")):
            if key in entry:
                rows.append(
                    {
                        "model_name": baseline_name,
                        "model_version": "baseline",
                        "system_id": system_id,
                        "metric_name": m_name,
                        "metric_value": float(entry[key]),
                        "scope": scope,
                        "horizon_min": horizon,
                        "run_id": run_id,
                        "evaluated_at": ts,
                    }
                )
        for m_name in ("mae_improvement_pct", "rmse_improvement_pct"):
            if m_name in entry:
                rows.append(
                    {
                        "model_name": model_name,
                        "model_version": model_version,
                        "system_id": system_id,
                        "metric_name": m_name,
                        "metric_value": float(entry[m_name]),
                        "scope": scope,
                        "horizon_min": horizon,
                        "run_id": run_id,
                        "evaluated_at": ts,
                    }
                )
    return rows


def log_metrics_to_clickhouse(
    rows: Sequence[Mapping[str, Any]],
    writer: Any | None = None,
) -> int:
    """Write `model_metrics` rows to ClickHouse via `ClickHouseWriter.write_metrics`."""
    if not rows:
        return 0
    if writer is None:
        from serving.libs.ch_writer.ch_writer import ClickHouseWriter

        writer = ClickHouseWriter()
    return int(writer.write_metrics(rows))
