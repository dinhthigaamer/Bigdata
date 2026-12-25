"""ML-07: Real-time 5-minute forecasting inference service.

Reads recent `station_status_rt`, `dim_station`, and `weather_latest` from
ClickHouse, builds causal 5-minute features via `ml.features.build_features_at`,
loads `models/latest` from `ml.registry`, and writes idempotent predictions to
`bigdata.forecast_rt`.
"""
from __future__ import annotations

import argparse
import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Protocol, Sequence

import pandas as pd

from ml.features import build_features_at
from ml.registry import ArtifactStore, LocalArtifactStore, S3ArtifactStore, load_model_bundle

logger = logging.getLogger(__name__)

HORIZONS = (15, 30, 60)

DEFAULT_INTERVAL_SECONDS = 300
DEFAULT_LOOKBACK_MINUTES = 90
DEFAULT_MODEL_NAME = "lightgbm_forecaster"


class ForecastDataReader(Protocol):
    """Minimal interface for reading real-time inputs from ClickHouse."""

    def read_station_status_rt(self, since: datetime, until: datetime) -> pd.DataFrame: ...
    def read_station_info(self) -> pd.DataFrame: ...
    def read_weather_latest(self, since: datetime, until: datetime) -> pd.DataFrame: ...


class ForecastWriter(Protocol):
    """Minimal interface for writing `forecast_rt` rows."""

    def write_forecast(self, rows: Sequence[dict[str, Any]]) -> int: ...


class ClickHouseForecastReader:
    """Reads `station_status_rt`, `dim_station`, and `weather_latest` from ClickHouse."""

    def __init__(self, client: Any, database: str = "bigdata") -> None:
        self.client = client
        self.database = database

    def _query_df(self, sql: str, parameters: dict[str, Any] | None = None) -> pd.DataFrame:
        res = self.client.query(sql, parameters=parameters or {})
        return pd.DataFrame(res.result_rows, columns=res.column_names)

    def read_station_status_rt(self, since: datetime, until: datetime) -> pd.DataFrame:
        sql = f"""
        SELECT
            system_id,
            station_id,
            event_ts AS last_reported,
            num_bikes_available,
            num_docks_available,
            num_ebikes_available,
            is_virtual
        FROM {self.database}.station_status_rt FINAL
        WHERE event_ts >= {{since:DateTime64(3, 'UTC')}}
          AND event_ts <= {{until:DateTime64(3, 'UTC')}}
        """
        return self._query_df(sql, {"since": since, "until": until})

    def read_station_info(self) -> pd.DataFrame:
        sql = f"""
        SELECT
            system_id,
            station_id,
            capacity,
            is_virtual
        FROM {self.database}.dim_station FINAL
        """
        return self._query_df(sql)

    def read_weather_latest(self, since: datetime, until: datetime) -> pd.DataFrame:
        sql = f"""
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
        FROM {self.database}.weather_latest FINAL
        WHERE time >= {{since:DateTime('UTC')}}
          AND time <= {{until:DateTime('UTC')}}
        """
        return self._query_df(sql, {"since": since, "until": until})


@dataclass(frozen=True)
class InferenceResult:
    """Summary of a single 5-minute inference cycle."""

    forecast_ts: datetime
    stations_scored: int
    rows_written: int
    model_version: str


def floor_to_bucket(ts: datetime | pd.Timestamp | None = None, bucket_minutes: int = 5) -> datetime:
    """Floor a timestamp to the nearest UTC `bucket_minutes` boundary."""
    t = pd.Timestamp.now(tz="UTC") if ts is None else pd.Timestamp(ts)
    if t.tzinfo is None:
        t = t.tz_localize("UTC")
    else:
        t = t.tz_convert("UTC")
    return t.floor(f"{bucket_minutes}min").to_pydatetime()


def build_forecast_rt_rows(
    features_df: pd.DataFrame,
    preds: dict[str, Any] | pd.DataFrame,
    *,
    forecast_ts: datetime,
    model_name: str = DEFAULT_MODEL_NAME,
    model_version: str = "",
    horizons: Sequence[int] = HORIZONS,
) -> list[dict[str, Any]]:
    """Format model predictions into deduplicated `bigdata.forecast_rt` rows."""
    if features_df.empty or len(preds) == 0:
        return []

    dedup: dict[tuple[str, str, datetime, int, str], dict[str, Any]] = {}
    for idx in range(len(features_df)):
        sys_id = str(features_df.iloc[idx]["system_id"])
        stn_id = str(features_df.iloc[idx]["station_id"])
        for h in horizons:
            col = f"label_bikes_{h}m"
            if col not in preds:
                continue
            series = preds[col]
            pred_val = float(series.iloc[idx] if hasattr(series, "iloc") else series[idx])
            target_ts = forecast_ts + timedelta(minutes=int(h))
            key = (sys_id, stn_id, target_ts, int(h), model_name)
            dedup[key] = {
                "system_id": sys_id,
                "station_id": stn_id,
                "forecast_ts": forecast_ts,
                "target_ts": target_ts,
                "horizon_min": int(h),
                "pred_bikes": max(0.0, pred_val),
                "pred_inflow": 0.0,
                "pred_outflow": 0.0,
                "lower_bound": 0.0,
                "upper_bound": 0.0,
                "model_name": model_name,
                "model_version": model_version,
            }
    return list(dedup.values())


def run_once(
    reader: ForecastDataReader,
    writer: ForecastWriter,
    store: ArtifactStore,
    *,
    now: datetime | None = None,
    model_prefix: str = "models/latest",
    model_name: str = DEFAULT_MODEL_NAME,
    lookback_minutes: int = DEFAULT_LOOKBACK_MINUTES,
) -> InferenceResult:
    """Execute one 5-minute inference cycle and write `forecast_rt` rows."""
    forecast_ts = floor_to_bucket(now)
    since = forecast_ts - timedelta(minutes=lookback_minutes)

    forecaster, metrics, _schema = load_model_bundle(store, prefix=model_prefix)
    model_version = str(metrics.get("model_version") or metrics.get("version", ""))

    status_df = reader.read_station_status_rt(since, forecast_ts)
    info_df = reader.read_station_info()
    weather_df = reader.read_weather_latest(since - timedelta(hours=2), forecast_ts)

    if status_df.empty:
        logger.warning("No station_status_rt rows found between %s and %s", since, forecast_ts)
        return InferenceResult(
            forecast_ts=forecast_ts,
            stations_scored=0,
            rows_written=0,
            model_version=model_version,
        )

    features_df = build_features_at(
        status_df,
        info_df,
        weather_df,
        t=forecast_ts,
        include_labels=False,
    )
    if features_df.empty:
        return InferenceResult(
            forecast_ts=forecast_ts,
            stations_scored=0,
            rows_written=0,
            model_version=model_version,
        )

    preds_df = forecaster.predict(features_df)
    rows = build_forecast_rt_rows(
        features_df,
        preds_df,
        forecast_ts=forecast_ts,
        model_name=model_name,
        model_version=model_version,
    )
    written = writer.write_forecast(rows) if rows else 0
    return InferenceResult(
        forecast_ts=forecast_ts,
        stations_scored=len(features_df),
        rows_written=written,
        model_version=model_version,
    )


def run_loop(
    reader: ForecastDataReader,
    writer: ForecastWriter,
    store: ArtifactStore,
    *,
    interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
    max_iterations: int | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    model_prefix: str = "models/latest",
    model_name: str = DEFAULT_MODEL_NAME,
) -> list[InferenceResult]:
    """Run inference in a 5-minute loop (or `max_iterations` cycles)."""
    results: list[InferenceResult] = []
    iteration = 0
    while max_iterations is None or iteration < max_iterations:
        cycle_start = time.monotonic()
        try:
            res = run_once(
                reader,
                writer,
                store,
                now=now_fn(),
                model_prefix=model_prefix,
                model_name=model_name,
            )
            results.append(res)
            logger.info(
                "Inference cycle %s: ts=%s stations=%d rows=%d version=%s",
                iteration + 1,
                res.forecast_ts.isoformat(),
                res.stations_scored,
                res.rows_written,
                res.model_version,
            )
        except Exception:
            logger.exception("Inference cycle %s failed", iteration + 1)

        iteration += 1
        if max_iterations is not None and iteration >= max_iterations:
            break
        elapsed = time.monotonic() - cycle_start
        sleep_for = max(0.0, interval_seconds - elapsed)
        if sleep_for > 0:
            sleep_fn(sleep_for)
    return results


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="ML-07: 5-minute real-time bike forecasting")
    parser.add_argument("--once", action="store_true", help="Run a single inference cycle and exit")
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL_SECONDS, help="Loop interval in seconds")
    parser.add_argument("--store-dir", type=str, default=None, help="Local artifact store directory (overrides S3)")
    parser.add_argument("--ch-host", type=str, default=os.getenv("CH_HOST", "localhost"))
    parser.add_argument("--ch-port", type=int, default=int(os.getenv("CH_PORT", "8123")))
    parser.add_argument("--ch-database", type=str, default=os.getenv("CH_DATABASE", "bigdata"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = _build_arg_parser().parse_args(argv)

    from serving.libs.ch_writer.ch_writer import ClickHouseConfig, ClickHouseWriter

    ch_config = ClickHouseConfig(host=args.ch_host, port=args.ch_port, database=args.ch_database)
    writer = ClickHouseWriter(config=ch_config)
    reader = ClickHouseForecastReader(writer.client, database=args.ch_database)
    store: ArtifactStore = LocalArtifactStore(args.store_dir) if args.store_dir else S3ArtifactStore()

    if args.once:
        run_once(reader, writer, store)
    else:
        run_loop(reader, writer, store, interval_seconds=args.interval)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
