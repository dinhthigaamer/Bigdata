"""Unit tests for ML-04 K-Means station clustering."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from ml.clustering import (
    CLUSTER_FEATURE_COLS,
    DEFAULT_CLUSTER_NAMES_3,
    KMeansClusterer,
    build_station_features,
    load_station_logs_from_clickhouse,
    main as clustering_main,
    name_clusters,
    select_k,
    to_cluster_rows,
)


def _make_synthetic_station_logs() -> pd.DataFrame:
    rows = []
    # Group A: low activity residential (3 stations)
    for s in ["s_low_1", "s_low_2", "s_low_3"]:
        for h in [10, 14]:
            rows.append(
                {
                    "system_id": "citibike",
                    "station_id": s,
                    "bikes_available": 5,
                    "capacity": 20,
                    "inflow_5m": 0.2,
                    "outflow_5m": 0.2,
                    "hour": h,
                }
            )
    # Group B: balanced commuter (3 stations)
    for s in ["s_mid_1", "s_mid_2", "s_mid_3"]:
        for h in [8, 17]:
            rows.append(
                {
                    "system_id": "citibike",
                    "station_id": s,
                    "bikes_available": 10,
                    "capacity": 20,
                    "inflow_5m": 3.0,
                    "outflow_5m": 3.0,
                    "hour": h,
                }
            )
    # Group C: high traffic hub (3 stations)
    for s in ["s_high_1", "s_high_2", "s_high_3"]:
        for h in [8, 18]:
            rows.append(
                {
                    "system_id": "citibike",
                    "station_id": s,
                    "bikes_available": 18,
                    "capacity": 20,
                    "inflow_5m": 10.0,
                    "outflow_5m": 9.0,
                    "hour": h,
                }
            )
    return pd.DataFrame(rows)


def test_build_station_features_aggregates_per_station() -> None:
    df = _make_synthetic_station_logs()
    station_df = build_station_features(df)

    assert len(station_df) == 9
    assert list(station_df.columns) == ["system_id", "station_id", *CLUSTER_FEATURE_COLS]
    low = station_df[station_df["station_id"] == "s_low_1"].iloc[0]
    assert np.isclose(low["avg_occupancy"], 0.25)
    assert np.isclose(low["total_activity"], 0.4)
    assert np.isclose(low["peak_ratio"], 0.0)


def test_select_k_and_kmeans_three_clusters() -> None:
    df = _make_synthetic_station_logs()
    station_df = build_station_features(df)
    X = station_df[CLUSTER_FEATURE_COLS].to_numpy(dtype=float)

    selection = select_k(X, k_range=(2, 3, 4))
    assert selection["best_k"] == 3

    km = KMeansClusterer(n_clusters=3, random_state=42)
    labels = km.fit_predict(X)
    assert len(set(labels)) == 3

    label_map = name_clusters(station_df, labels)
    assert set(label_map.values()) == set(DEFAULT_CLUSTER_NAMES_3)

    # Verify high traffic stations got the high_traffic_hub label
    high_idx = station_df.index[station_df["station_id"] == "s_high_1"][0]
    assert label_map[int(labels[high_idx])] == "high_traffic_hub"


def test_to_cluster_rows_matches_clickhouse_schema() -> None:
    df = _make_synthetic_station_logs()
    station_df = build_station_features(df)
    X = station_df[CLUSTER_FEATURE_COLS].to_numpy(dtype=float)

    km = KMeansClusterer(n_clusters=3, random_state=42)
    labels = km.fit_predict(X)
    label_map = name_clusters(station_df, labels)
    ts = datetime(2026, 12, 17, 0, 0, tzinfo=timezone.utc)
    rows = to_cluster_rows(station_df, labels, label_map, run_id="run-001", computed_at=ts)

    assert len(rows) == 9
    sample = rows[0]
    assert set(sample.keys()) == {
        "system_id",
        "run_id",
        "station_id",
        "cluster_id",
        "cluster_label",
        "features",
        "computed_at",
    }
    assert sample["run_id"] == "run-001"
    assert sample["computed_at"] == ts
    assert isinstance(sample["cluster_id"], int)
    assert isinstance(sample["features"], dict)
    assert set(sample["features"].keys()) == set(CLUSTER_FEATURE_COLS)


def test_cli_synthetic_and_output_json(tmp_path: Path) -> None:
    out_file = tmp_path / "clusters.json"
    clustering_main(["--synthetic", "--output-json", str(out_file)])
    assert out_file.exists()
    rows = json.loads(out_file.read_text(encoding="utf-8"))
    assert len(rows) == 9
    assert {r["cluster_label"] for r in rows} == set(DEFAULT_CLUSTER_NAMES_3)


def test_build_station_features_handles_virtual_station_nan_occupancy() -> None:
    df = pd.DataFrame([
        {
            "system_id": "lime_new_york",
            "station_id": "h3_882a100d67fffff",
            "bikes_available": 5.0,
            "capacity": float("nan"),
            "occupancy_rate": float("nan"),
        },
        {
            "system_id": "lyft_nyc",
            "station_id": "st_dock_1",
            "bikes_available": 10.0,
            "capacity": 20.0,
            "occupancy_rate": 0.5,
        },
    ])
    station_df = build_station_features(df)
    assert not station_df[CLUSTER_FEATURE_COLS].isna().any().any()
    virt = station_df[station_df["station_id"] == "h3_882a100d67fffff"].iloc[0]
    assert virt["avg_occupancy"] == 0.0
    assert virt["std_occupancy"] == 0.0


def test_load_station_logs_from_clickhouse_falls_back_to_batch() -> None:
    cols = [
        "system_id",
        "station_id",
        "bikes_available",
        "capacity",
        "inflow_5m",
        "outflow_5m",
        "net_flow_5m",
        "hour",
    ]

    class _FakeResult:
        def __init__(self, rows: list[tuple]) -> None:
            self.result_rows = rows
            self.column_names = cols

    class _FakeClient:
        def __init__(self) -> None:
            self.queries: list[str] = []

        def query(self, sql: str, parameters: dict | None = None) -> _FakeResult:
            self.queries.append(sql)
            if "station_flow_rt" in sql:
                return _FakeResult([])
            return _FakeResult([("lyft_nyc", "st_1", 10.0, 20, 3, 2, 1, 8)])

    client = _FakeClient()
    df = load_station_logs_from_clickhouse(client=client, database="bigdata", lookback_days=7)

    assert len(client.queries) == 2
    assert "station_flow_rt" in client.queries[0]
    assert "station_flow_batch" in client.queries[1]
    assert len(df) == 1
    assert df.iloc[0]["station_id"] == "st_1"
    features = build_station_features(df)
    assert np.isclose(features.iloc[0]["avg_occupancy"], 0.5)
    assert np.isclose(features.iloc[0]["total_activity"], 5.0)
    assert np.isclose(features.iloc[0]["peak_ratio"], 1.0)
