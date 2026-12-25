"""Unit tests for ML-07 (`ml/inference.py`)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from ml.forecasting import LightGBMForecaster, _make_synthetic_dataset, run_forecasting_experiment
from ml.inference import ClickHouseForecastReader, HORIZONS, floor_to_bucket, run_loop, run_once
from ml.registry import LocalArtifactStore, register_model


class _InMemoryReader:
    def __init__(
        self,
        status_df: pd.DataFrame,
        info_df: pd.DataFrame,
        weather_df: pd.DataFrame,
    ) -> None:
        self._status = status_df
        self._info = info_df
        self._weather = weather_df

    def read_station_status_rt(self, since: datetime, until: datetime) -> pd.DataFrame:
        if self._status.empty:
            return self._status.copy()
        ts = pd.to_datetime(self._status["last_reported"], utc=True)
        return self._status[(ts >= pd.Timestamp(since)) & (ts <= pd.Timestamp(until))].copy()

    def read_station_info(self) -> pd.DataFrame:
        return self._info.copy()

    def read_weather_latest(self, since: datetime, until: datetime) -> pd.DataFrame:
        if self._weather.empty:
            return self._weather.copy()
        ts = pd.to_datetime(self._weather["time"], utc=True)
        return self._weather[(ts >= pd.Timestamp(since)) & (ts <= pd.Timestamp(until))].copy()


class _InMemoryWriter:
    def __init__(self) -> None:
        self.batches: list[list[dict]] = []

    def write_forecast(self, rows) -> int:
        batch = list(rows)
        self.batches.append(batch)
        return len(batch)


def _setup_latest_model(tmp_path: Path) -> LocalArtifactStore:
    df = _make_synthetic_dataset(n_steps=150, n_stations=3)
    exp = run_forecasting_experiment(df)
    forecaster = LightGBMForecaster().fit(df)
    store = LocalArtifactStore(tmp_path)
    register_model(forecaster, exp["test_comparison"], store, run_id="test-run")
    return store


def _make_rt_inputs(now: datetime):
    rows = []
    for mins_ago in range(0, 75, 5):
        ts = now - timedelta(minutes=mins_ago)
        for stn_idx in range(1, 4):
            rows.append(
                {
                    "system_id": "bixi",
                    "station_id": f"stn_{stn_idx}",
                    "last_reported": ts,
                    "bikes_available": 10 + stn_idx,
                    "docks_available": 10 - stn_idx,
                    "ebikes_available": 2,
                }
            )
    status_df = pd.DataFrame(rows)
    info_df = pd.DataFrame(
        [
            {"system_id": "bixi", "station_id": f"stn_{i}", "capacity": 20}
            for i in range(1, 4)
        ]
    )
    weather_df = pd.DataFrame(
        [
            {
                "location_id": "montreal",
                "time": now - timedelta(minutes=10),
                "temperature_2m": 18.5,
                "relative_humidity_2m": 60.0,
                "precipitation": 0.0,
                "wind_speed_10m": 12.0,
                "weather_code": 1,
            }
        ]
    )
    return status_df, info_df, weather_df


def test_floor_to_bucket() -> None:
    dt = datetime(2026, 12, 16, 12, 7, 42, tzinfo=timezone.utc)
    assert floor_to_bucket(dt) == datetime(2026, 12, 16, 12, 5, 0, tzinfo=timezone.utc)


def test_run_once_and_loop_write_to_forecast_rt(tmp_path: Path) -> None:
    store = _setup_latest_model(tmp_path)
    now = datetime(2026, 12, 16, 12, 7, 30, tzinfo=timezone.utc)
    status_df, info_df, weather_df = _make_rt_inputs(floor_to_bucket(now))
    reader = _InMemoryReader(status_df, info_df, weather_df)
    writer = _InMemoryWriter()

    res1 = run_once(reader, writer, store, now=now)
    assert res1.stations_scored == 3
    assert res1.rows_written == 3 * len(HORIZONS)
    assert res1.forecast_ts == datetime(2026, 12, 16, 12, 5, 0, tzinfo=timezone.utc)

    # Re-running in the same 5-minute window produces identical ReplacingMergeTree keys
    res2 = run_once(reader, writer, store, now=now + timedelta(seconds=45))
    keys1 = {
        (r["system_id"], r["station_id"], r["target_ts"], r["horizon_min"], r["model_name"])
        for r in writer.batches[0]
    }
    keys2 = {
        (r["system_id"], r["station_id"], r["target_ts"], r["horizon_min"], r["model_name"])
        for r in writer.batches[1]
    }
    assert keys1 == keys2
    assert res2.rows_written == res1.rows_written

    # Loop test with 2 iterations
    sleeps: list[float] = []
    loop_results = run_loop(
        reader,
        writer,
        store,
        interval_seconds=300,
        max_iterations=2,
        sleep_fn=sleeps.append,
        now_fn=lambda: now,
    )
    assert len(loop_results) == 2
    assert len(sleeps) == 1


def test_run_once_handles_empty_status(tmp_path: Path) -> None:
    store = _setup_latest_model(tmp_path)
    reader = _InMemoryReader(pd.DataFrame(), pd.DataFrame(), pd.DataFrame())
    writer = _InMemoryWriter()

    res = run_once(reader, writer, store, now=datetime(2026, 12, 16, 12, 5, 0, tzinfo=timezone.utc))
    assert res.stations_scored == 0
    assert res.rows_written == 0
    assert writer.batches == []


def test_clickhouse_reader_sql_matches_schema() -> None:
    queries: list[str] = []

    class _FakeResult:
        result_rows: list = []
        column_names: list[str] = []

    class _FakeClient:
        def query(self, sql: str, parameters=None):
            queries.append(sql)
            return _FakeResult()

    reader = ClickHouseForecastReader(_FakeClient(), database="bigdata")
    now = datetime(2026, 12, 16, 12, 5, 0, tzinfo=timezone.utc)
    reader.read_station_status_rt(now - timedelta(minutes=60), now)
    reader.read_station_info()
    reader.read_weather_latest(now - timedelta(minutes=120), now)

    status_sql, info_sql, weather_sql = queries
    assert "num_bikes_available" in status_sql
    assert "is_virtual" in status_sql
    assert "bikes_available AS" not in status_sql
    assert "is_virtual" in info_sql
    assert "data_type" in weather_sql
    assert "fetch_time" in weather_sql
    assert "DateTime('UTC')" in weather_sql
