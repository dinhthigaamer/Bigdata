"""ML-04: K-Means station clustering (k=3, k selection, cluster naming, ClickHouse output).

Clusters bike-sharing stations by usage patterns (occupancy, inflow/outflow,
activity, and peak-hour ratio) and formats results for `bigdata.station_cluster_batch`.
"""
from __future__ import annotations

import argparse
import json
import os
import pickle
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Sequence

import numpy as np
import pandas as pd

CLUSTER_FEATURE_COLS: list[str] = [
    "avg_occupancy",
    "std_occupancy",
    "avg_inflow",
    "avg_outflow",
    "avg_net_flow",
    "total_activity",
    "peak_ratio",
]

DEFAULT_CLUSTER_NAMES_3: tuple[str, str, str] = (
    "low_activity_residential",
    "balanced_commuter",
    "high_traffic_hub",
)


def build_station_features(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate station-time observations into one feature row per (system_id, station_id)."""
    if df.empty:
        return pd.DataFrame(columns=["system_id", "station_id", *CLUSTER_FEATURE_COLS])

    work = df.copy()
    if "system_id" not in work.columns:
        work["system_id"] = "default"
    if "station_id" not in work.columns:
        raise ValueError("Input DataFrame must contain 'station_id'.")

    if "occupancy_rate" not in work.columns:
        if {"bikes_available", "capacity"}.issubset(work.columns):
            cap = work["capacity"].replace(0, np.nan)
            work["occupancy_rate"] = (work["bikes_available"] / cap).fillna(0.0)
        else:
            work["occupancy_rate"] = 0.0

    work["inflow_5m"] = work["inflow_5m"].astype(float) if "inflow_5m" in work.columns else 0.0
    work["outflow_5m"] = work["outflow_5m"].astype(float) if "outflow_5m" in work.columns else 0.0
    if "net_flow_5m" in work.columns:
        work["net_flow_5m"] = work["net_flow_5m"].astype(float)
    else:
        work["net_flow_5m"] = work["inflow_5m"] - work["outflow_5m"]

    if "is_peak_hour" in work.columns:
        work["_peak"] = work["is_peak_hour"].astype(float)
    elif "hour" in work.columns:
        work["_peak"] = work["hour"].isin([7, 8, 9, 17, 18, 19]).astype(float)
    else:
        work["_peak"] = 0.0

    grouped = work.groupby(["system_id", "station_id"], as_index=False).agg(
        avg_occupancy=("occupancy_rate", "mean"),
        std_occupancy=("occupancy_rate", "std"),
        avg_inflow=("inflow_5m", "mean"),
        avg_outflow=("outflow_5m", "mean"),
        avg_net_flow=("net_flow_5m", "mean"),
        peak_ratio=("_peak", "mean"),
    )
    grouped["avg_occupancy"] = grouped["avg_occupancy"].fillna(0.0)
    grouped["std_occupancy"] = grouped["std_occupancy"].fillna(0.0)
    grouped["total_activity"] = grouped["avg_inflow"] + grouped["avg_outflow"]

    return grouped[["system_id", "station_id", *CLUSTER_FEATURE_COLS]]


class KMeansClusterer:
    """Deterministic K-Means with k-means++ initialization and z-score scaling."""

    def __init__(
        self,
        n_clusters: int = 3,
        max_iter: int = 300,
        tol: float = 1e-6,
        random_state: int = 42,
    ) -> None:
        if n_clusters < 1:
            raise ValueError("n_clusters must be >= 1.")
        self.n_clusters = n_clusters
        self.max_iter = max_iter
        self.tol = tol
        self.random_state = random_state
        self.mean_: np.ndarray | None = None
        self.std_: np.ndarray | None = None
        self.centroids_: np.ndarray | None = None
        self.inertia_: float = 0.0

    def _scale(self, X: np.ndarray, fit: bool = False) -> np.ndarray:
        arr = np.asarray(X, dtype=float)
        if fit:
            self.mean_ = arr.mean(axis=0)
            self.std_ = np.where(arr.std(axis=0) > 1e-12, arr.std(axis=0), 1.0)
        if self.mean_ is None or self.std_ is None:
            raise RuntimeError("Model must be fitted before calling predict.")
        return (arr - self.mean_) / self.std_

    def _init_centroids(self, X_scaled: np.ndarray, rng: np.random.Generator) -> np.ndarray:
        n_samples = X_scaled.shape[0]
        k = min(self.n_clusters, n_samples)
        centroids = np.empty((k, X_scaled.shape[1]), dtype=float)
        centroids[0] = X_scaled[rng.integers(0, n_samples)]
        for i in range(1, k):
            dists = np.min(
                np.sum((X_scaled[:, None, :] - centroids[None, :i, :]) ** 2, axis=2),
                axis=1,
            )
            total = dists.sum()
            if total <= 0:
                centroids[i] = X_scaled[rng.integers(0, n_samples)]
            else:
                probs = dists / total
                centroids[i] = X_scaled[rng.choice(n_samples, p=probs)]
        return centroids

    def fit(self, X: np.ndarray | pd.DataFrame) -> "KMeansClusterer":
        X_scaled = self._scale(np.asarray(X, dtype=float), fit=True)
        n_samples = X_scaled.shape[0]
        if n_samples == 0:
            raise ValueError("Cannot fit KMeansClusterer on empty data.")
        if n_samples < self.n_clusters:
            raise ValueError(
                f"n_samples ({n_samples}) must be >= n_clusters ({self.n_clusters})."
            )

        rng = np.random.default_rng(self.random_state)
        centroids = self._init_centroids(X_scaled, rng)

        for _ in range(self.max_iter):
            dists = np.sum((X_scaled[:, None, :] - centroids[None, :, :]) ** 2, axis=2)
            labels = np.argmin(dists, axis=1)
            new_centroids = np.copy(centroids)
            for c in range(self.n_clusters):
                mask = labels == c
                if np.any(mask):
                    new_centroids[c] = X_scaled[mask].mean(axis=0)
            shift = np.max(np.linalg.norm(new_centroids - centroids, axis=1))
            centroids = new_centroids
            if shift <= self.tol:
                break

        self.centroids_ = centroids
        final_dists = np.sum((X_scaled[:, None, :] - centroids[None, :, :]) ** 2, axis=2)
        self.inertia_ = float(np.min(final_dists, axis=1).sum())
        return self

    def predict(self, X: np.ndarray | pd.DataFrame) -> np.ndarray:
        if self.centroids_ is None:
            raise RuntimeError("Model must be fitted before calling predict.")
        X_scaled = self._scale(np.asarray(X, dtype=float), fit=False)
        dists = np.sum((X_scaled[:, None, :] - self.centroids_[None, :, :]) ** 2, axis=2)
        return np.argmin(dists, axis=1).astype(int)

    def fit_predict(self, X: np.ndarray | pd.DataFrame) -> np.ndarray:
        return self.fit(X).predict(X)


def silhouette_score(X: np.ndarray, labels: np.ndarray) -> float:
    """Compute mean silhouette score for clustering quality evaluation."""
    unique = np.unique(labels)
    n = len(X)
    if len(unique) < 2 or n <= len(unique):
        return 0.0

    # Pairwise Euclidean distances
    diff = X[:, None, :] - X[None, :, :]
    dist_matrix = np.sqrt(np.sum(diff ** 2, axis=2))

    scores = np.zeros(n, dtype=float)
    for i in range(n):
        own_label = labels[i]
        own_mask = labels == own_label
        own_count = np.sum(own_mask)
        a_i = dist_matrix[i, own_mask].sum() / (own_count - 1) if own_count > 1 else 0.0

        b_i = np.inf
        for other in unique:
            if other == own_label:
                continue
            other_mask = labels == other
            b_i = min(b_i, float(dist_matrix[i, other_mask].mean()))

        denom = max(a_i, b_i)
        scores[i] = (b_i - a_i) / denom if denom > 0 else 0.0

    return float(scores.mean())


def select_k(
    X: np.ndarray | pd.DataFrame,
    k_range: Sequence[int] = (2, 3, 4, 5),
    random_state: int = 42,
) -> dict[str, object]:
    """Evaluate k values using inertia (elbow) and silhouette score."""
    arr = np.asarray(X, dtype=float)
    results: list[dict[str, float | int]] = []
    best_k = int(k_range[0])
    best_sil = -1.0

    for k in k_range:
        if k < 2 or k >= len(arr):
            continue
        km = KMeansClusterer(n_clusters=k, random_state=random_state)
        labels = km.fit_predict(arr)
        scaled = km._scale(arr, fit=False)
        sil = silhouette_score(scaled, labels)
        results.append({"k": int(k), "inertia": km.inertia_, "silhouette": sil})
        if sil > best_sil:
            best_sil = sil
            best_k = int(k)

    return {"best_k": best_k, "candidates": results}


def name_clusters(
    station_df: pd.DataFrame,
    labels: np.ndarray,
) -> dict[int, str]:
    """Assign semantic names to clusters ordered by activity/occupancy."""
    unique_labels = sorted(int(c) for c in np.unique(labels))
    if len(unique_labels) != 3:
        return {c: f"cluster_{c}" for c in unique_labels}

    tmp = station_df.copy()
    tmp["_cluster"] = labels
    stats = tmp.groupby("_cluster")[["total_activity", "avg_occupancy"]].mean()
    # Sort ascending by (total_activity, avg_occupancy)
    ordered = stats.sort_values(["total_activity", "avg_occupancy"]).index.tolist()
    return {int(cid): DEFAULT_CLUSTER_NAMES_3[idx] for idx, cid in enumerate(ordered)}


def to_cluster_rows(
    station_df: pd.DataFrame,
    labels: np.ndarray,
    label_map: dict[int, str],
    feature_cols: Sequence[str] = CLUSTER_FEATURE_COLS,
    run_id: str | None = None,
    computed_at: datetime | None = None,
) -> list[dict[str, object]]:
    """Format cluster assignments as rows for `bigdata.station_cluster_batch`."""
    rid = run_id or uuid.uuid4().hex
    ts = computed_at or datetime.now(timezone.utc)
    rows: list[dict[str, object]] = []

    for idx, (_, row) in enumerate(station_df.iterrows()):
        cid = int(labels[idx])
        feat_map = {col: float(row[col]) for col in feature_cols if col in station_df.columns}
        rows.append(
            {
                "system_id": str(row["system_id"]),
                "run_id": rid,
                "station_id": str(row["station_id"]),
                "cluster_id": cid,
                "cluster_label": label_map.get(cid, f"cluster_{cid}"),
                "features": feat_map,
                "computed_at": ts,
            }
        )
    return rows


def write_clusters_to_clickhouse(rows: Iterable[dict[str, object]]) -> int:
    """Write formatted cluster rows to ClickHouse `station_cluster_batch`."""
    from serving.libs.ch_writer.ch_writer import ClickHouseWriter

    writer = ClickHouseWriter()
    return writer.write_clusters(rows)


def load_station_logs_from_clickhouse(
    client: object | None = None,
    database: str | None = None,
    lookback_days: int = 7,
) -> pd.DataFrame:
    """Load real station activity logs from ClickHouse (`station_flow_rt`, fallback `station_flow_batch`)."""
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

    rt_sql = f"""
    SELECT
        f.system_id AS system_id,
        f.station_id AS station_id,
        f.avg_bikes AS bikes_available,
        d.capacity AS capacity,
        f.bikes_in AS inflow_5m,
        f.bikes_out AS outflow_5m,
        f.net_flow AS net_flow_5m,
        toHour(f.window_start) AS hour
    FROM {db}.station_flow_rt AS f FINAL
    LEFT JOIN (
        SELECT system_id, station_id, capacity
        FROM {db}.dim_station FINAL
    ) AS d USING (system_id, station_id)
    WHERE f.window_start >= {{since:DateTime64(3, 'UTC')}}
    """
    res = client.query(rt_sql, parameters={"since": since})
    if res.result_rows:
        return pd.DataFrame(res.result_rows, columns=res.column_names)

    batch_sql = f"""
    SELECT
        f.system_id AS system_id,
        f.station_id AS station_id,
        f.avg_bikes AS bikes_available,
        d.capacity AS capacity,
        f.bikes_in AS inflow_5m,
        f.bikes_out AS outflow_5m,
        f.net_flow AS net_flow_5m,
        toHour(f.hour_ts) AS hour
    FROM {db}.station_flow_batch AS f FINAL
    LEFT JOIN (
        SELECT system_id, station_id, capacity
        FROM {db}.dim_station FINAL
    ) AS d USING (system_id, station_id)
    WHERE f.hour_ts >= {{since:DateTime('UTC')}}
    """
    res = client.query(batch_sql, parameters={"since": since})
    return pd.DataFrame(res.result_rows, columns=res.column_names)


def _make_synthetic_station_logs(n_stations_per_group: int = 3) -> pd.DataFrame:
    """Generate deterministic synthetic station activity logs for smoke testing."""
    rows: list[dict[str, object]] = []
    groups = [
        ("low", 5, 0.2, 0.2, [10, 14]),
        ("mid", 10, 3.0, 3.0, [8, 17]),
        ("high", 18, 10.0, 9.0, [8, 18]),
    ]
    for prefix, bikes, inflow, outflow, hours in groups:
        for i in range(n_stations_per_group):
            station_id = f"s_{prefix}_{i + 1}"
            for h in hours:
                rows.append(
                    {
                        "system_id": "citibike",
                        "station_id": station_id,
                        "bikes_available": bikes,
                        "capacity": 20,
                        "inflow_5m": inflow,
                        "outflow_5m": outflow,
                        "hour": h,
                    }
                )
    return pd.DataFrame(rows)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run ML-04 K-Means station clustering.")
    parser.add_argument("--input", help="Path to CSV or Parquet station data.")
    parser.add_argument("--from-ch", action="store_true", help="Load real station logs from ClickHouse.")
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=7,
        help="Lookback window in days when using --from-ch (default: 7).",
    )
    parser.add_argument("--synthetic", action="store_true", help="Run on synthetic station data.")
    parser.add_argument("--k", type=int, default=3, help="Number of clusters (default: 3).")
    parser.add_argument("--select-k", action="store_true", help="Evaluate k in [2..5] first.")
    parser.add_argument("--output-json", help="Optional path to save cluster rows JSON.")
    parser.add_argument("--model-output", help="Optional path to save fitted KMeans model bundle as .pkl.")
    parser.add_argument("--write-ch", action="store_true", help="Write results to ClickHouse.")
    args = parser.parse_args(argv)

    if args.synthetic:
        df = _make_synthetic_station_logs()
    elif args.from_ch:
        df = load_station_logs_from_clickhouse(lookback_days=args.lookback_days)
        if df.empty:
            print("No station flow rows found in ClickHouse; skipping clustering update.")
            return
    elif args.input:
        in_path = Path(args.input)
        df = pd.read_parquet(in_path) if in_path.suffix == ".parquet" else pd.read_csv(in_path)
    else:
        parser.error("One of --input, --from-ch, or --synthetic is required.")
        return
    station_df = build_station_features(df)
    X = station_df[CLUSTER_FEATURE_COLS].to_numpy(dtype=float)

    if args.select_k:
        selection = select_k(X)
        print(json.dumps({"k_selection": selection}, indent=2))

    km = KMeansClusterer(n_clusters=args.k)
    labels = km.fit_predict(X)
    label_map = name_clusters(station_df, labels)
    rows = to_cluster_rows(station_df, labels, label_map)

    if args.model_output:
        model_path = Path(args.model_output)
        model_path.parent.mkdir(parents=True, exist_ok=True)
        bundle = {
            "model": km,
            "label_map": label_map,
            "feature_cols": CLUSTER_FEATURE_COLS,
            "n_clusters": args.k,
        }
        tmp_path = model_path.with_name(f".{model_path.name}.{os.getpid()}.tmp")
        tmp_path.write_bytes(pickle.dumps(bundle))
        tmp_path.chmod(0o666)
        tmp_path.replace(model_path)
        print(f"Saved clustering model bundle to {model_path}")
    if args.output_json:
        Path(args.output_json).write_text(
            json.dumps(rows, indent=2, default=str), encoding="utf-8"
        )
    if args.write_ch:
        inserted = write_clusters_to_clickhouse(rows)
        print(f"Inserted {inserted} rows into station_cluster_batch.")
    else:
        print(f"Clustered {len(rows)} stations into {len(label_map)} clusters: {label_map}")


if __name__ == "__main__":
    main()
