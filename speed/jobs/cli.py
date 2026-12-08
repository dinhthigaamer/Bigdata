"""CLI argument parser for Layer 3 (Speed Layer) Job A."""
import argparse
import os
from typing import Optional

from common.envelope import (
    StationInfoEnvelope,
    StationStatusEnvelope,
    WeatherEnvelope,
)
from speed.lib.config import VALID_WATERMARK_MODES

VALID_SINK_MODES = ("console", "jsonl", "clickhouse", "both", "all")


def _first_env(*names: str, allow_empty: bool = False) -> Optional[str]:
    for name in names:
        val = os.getenv(name)
        if val is not None and (allow_empty or val != ""):
            return val
    return None


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    """Parse CLI arguments for Job A streaming runner."""
    ap = argparse.ArgumentParser(
        description="Job A: Kafka -> Spark Streaming -> station_status_rt / weather_latest / ClickHouse"
    )
    ap.add_argument(
        "--config",
        default="speed/config.yaml",
        help="Path to shared YAML configuration (default: speed/config.yaml)",
    )
    ap.add_argument(
        "--kafka",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers (default: $KAFKA_BOOTSTRAP_SERVERS or localhost:9092)",
    )
    ap.add_argument(
        "--topic",
        default=StationStatusEnvelope.topic,
        help=f"Kafka station_status topic (default: {StationStatusEnvelope.topic})",
    )
    ap.add_argument(
        "--info-topic",
        default=StationInfoEnvelope.topic,
        help=f"Kafka station_information topic (default: {StationInfoEnvelope.topic})",
    )
    ap.add_argument(
        "--weather-topic",
        default=WeatherEnvelope.topic,
        help=f"Kafka weather topic (default: {WeatherEnvelope.topic})",
    )
    ap.add_argument(
        "--disable-aux-streams",
        action="store_true",
        help="Run only the station_status stream (skip station_information and weather streams)",
    )
    ap.add_argument(
        "--starting-offsets",
        default="earliest",
        choices=["earliest", "latest"],
        help="Kafka startingOffsets when no checkpoint exists",
    )
    ap.add_argument(
        "--watermark",
        default=None,
        help="Spark watermark delay (default: from speed/config.yaml)",
    )
    ap.add_argument(
        "--watermark-mode",
        default=None,
        choices=list(VALID_WATERMARK_MODES),
        help="Column driving watermark ('last_reported' or 'snapshot_ts', default: from speed/config.yaml)",
    )
    ap.add_argument(
        "--trigger",
        default=None,
        help="Micro-batch processingTime trigger (default: from speed/config.yaml)",
    )
    ap.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=None,
        help="Optional maxOffsetsPerTrigger",
    )
    ap.add_argument(
        "--checkpoint",
        default="checkpoints/job_a_console",
        help="Spark checkpoint directory",
    )
    ap.add_argument(
        "--shuffle-partitions",
        type=int,
        default=4,
        help="spark.sql.shuffle.partitions",
    )
    ap.add_argument(
        "--num-rows",
        type=int,
        default=50,
        help="Max rows printed per micro-batch",
    )
    ap.add_argument(
        "--once",
        action="store_true",
        help="Process all available data and stop (availableNow=True)",
    )
    ap.add_argument(
        "--sink",
        default=os.getenv("SPEED_SINK") or None,
        choices=list(VALID_SINK_MODES),
        help="Output sink mode (default: $SPEED_SINK or storage.sink in config.yaml)",
    )
    ap.add_argument(
        "--clickhouse-host",
        default=_first_env("CH_HOST", "CLICKHOUSE_HOST"),
        help="ClickHouse HTTP host (default: $CH_HOST / $CLICKHOUSE_HOST or config.yaml)",
    )
    ch_port_env = _first_env("CH_PORT", "CLICKHOUSE_PORT")
    ap.add_argument(
        "--clickhouse-port",
        type=int,
        default=int(ch_port_env) if ch_port_env else None,
        help="ClickHouse HTTP port (default: $CH_PORT / $CLICKHOUSE_PORT or config.yaml)",
    )
    ap.add_argument(
        "--clickhouse-db",
        default=_first_env("CH_DB", "CH_DATABASE", "CLICKHOUSE_DB"),
        help="ClickHouse database name (default: $CH_DB / $CLICKHOUSE_DB or config.yaml)",
    )
    ap.add_argument(
        "--clickhouse-user",
        default=_first_env("CH_USER", "CLICKHOUSE_USER"),
        help="ClickHouse username (default: $CH_USER / $CLICKHOUSE_USER or config.yaml)",
    )
    ap.add_argument(
        "--clickhouse-password",
        default=_first_env("CH_PASSWORD", "CLICKHOUSE_PASSWORD", allow_empty=True),
        help="ClickHouse password (default: $CH_PASSWORD / $CLICKHOUSE_PASSWORD or config.yaml)",
    )
    ap.add_argument(
        "--jsonl-dir",
        default=None,
        help="Directory for JSONL sink outputs (default: storage.jsonl_dir in config.yaml)",
    )
    return ap.parse_args(argv)
