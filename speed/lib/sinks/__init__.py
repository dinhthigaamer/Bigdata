"""Layer 3 output sink factory and backward-compatible public re-exports."""
from typing import Optional

from speed.lib.sinks.clickhouse import (
    ALERTS_LOG_COLUMNS,
    DEFAULT_DDL_DIR,
    DIM_STATION_COLUMNS,
    STATION_FLOW_RT_COLUMNS,
    STATION_STATUS_COLUMNS,
    WEATHER_LATEST_COLUMNS,
    ClickHouseSink,
)
from speed.lib.config import SpeedConfig
from speed.lib.sinks.base import (
    BaseSink,
    CompositeSink,
    ConsoleSink,
    JsonlSink,
    LatencyStats,
    _normalize_utc,
    _percentile,
    stamp_written_ts,
)

__all__ = [
    "ALERTS_LOG_COLUMNS",
    "BaseSink",
    "ClickHouseSink",
    "CompositeSink",
    "ConsoleSink",
    "DEFAULT_DDL_DIR",
    "DIM_STATION_COLUMNS",
    "JsonlSink",
    "LatencyStats",
    "STATION_FLOW_RT_COLUMNS",
    "STATION_STATUS_COLUMNS",
    "WEATHER_LATEST_COLUMNS",
    "build_sink",
    "stamp_written_ts",
]


def build_sink(
    mode: str,
    cfg: SpeedConfig,
    clickhouse_host: Optional[str] = None,
    clickhouse_port: Optional[int] = None,
    clickhouse_db: Optional[str] = None,
    clickhouse_user: Optional[str] = None,
    clickhouse_password: Optional[str] = None,
    jsonl_dir: Optional[str] = None,
    max_rows: int = 50,
) -> BaseSink:
    """Instantiate the configured sink mode: console | jsonl | clickhouse | both | all."""
    normalized = mode.lower().strip()
    ch_host = clickhouse_host or cfg.storage.clickhouse_host
    ch_port = clickhouse_port if clickhouse_port is not None else cfg.storage.clickhouse_port
    ch_db = clickhouse_db or cfg.storage.clickhouse_db
    ch_user = clickhouse_user or cfg.storage.clickhouse_user
    ch_password = clickhouse_password if clickhouse_password is not None else cfg.storage.clickhouse_password
    out_dir = jsonl_dir or cfg.storage.jsonl_dir

    def _make_clickhouse() -> ClickHouseSink:
        return ClickHouseSink(
            host=ch_host,
            port=ch_port,
            database=ch_db,
            username=ch_user,
            password=ch_password,
        )

    if normalized == "console":
        return ConsoleSink(max_rows=max_rows)
    if normalized == "jsonl":
        return JsonlSink(out_dir=out_dir)
    if normalized == "clickhouse":
        return _make_clickhouse()
    if normalized == "both":
        return CompositeSink([_make_clickhouse(), ConsoleSink(max_rows=max_rows)])
    if normalized == "all":
        return CompositeSink([_make_clickhouse(), JsonlSink(out_dir=out_dir), ConsoleSink(max_rows=max_rows)])
    raise ValueError(
        f"Unsupported sink mode={mode!r}. Expected one of ('console', 'jsonl', 'clickhouse', 'both', 'all')."
    )
