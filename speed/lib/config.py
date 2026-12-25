"""Shared configuration loader for Layer 3 (Speed Layer)."""
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional, Union

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config.yaml"
VALID_WATERMARK_MODES = ("last_reported", "snapshot_ts")


@dataclass
class StreamingConfig:
    """Spark Structured Streaming timing configuration."""

    watermark_delay: str = "10 minutes"
    trigger_interval: str = "5 seconds"
    watermark_mode: str = "snapshot_ts"


@dataclass
class DeltaConfig:
    """Thresholds for ΔBikes calculation and rebalance truck filtering."""

    rebalance_threshold: int = 15
    rebalance_ratio: float = 0.50
    max_gap_seconds: int = 1800


@dataclass
class AlertsConfig:
    """Thresholds, debounce cycles, cooldown, and log output for station alerts."""

    empty_threshold: int = 2
    full_threshold: int = 2
    consecutive_cycles: int = 3
    disconnected_seconds: int = 300
    low_battery_threshold: float = 20.0
    virtual_min_typical_bikes: int = 10
    low_battery_range_meters: float = 5000.0
    cooldown_seconds: int = 900
    log_path: str = "speed/logs/alerts_log.jsonl"


@dataclass
class StorageConfig:
    """Sink, TTL, and ClickHouse/JSONL storage settings for Layer 3."""

    sink: str = "both"
    station_status_rt_ttl_hours: int = 48
    clickhouse_host: str = "clickhouse"
    clickhouse_port: int = 8123
    clickhouse_db: str = "bigdata"
    clickhouse_user: str = "bigdata"
    clickhouse_password: str = "bigdata123"
    jsonl_dir: str = "speed/logs"


@dataclass
class MonitoringConfig:
    """Per-cycle monitoring metrics output and silent-station watchdog settings."""

    metrics_log_path: str = "speed/logs/metrics_log.jsonl"
    watchdog_interval_seconds: int = 30


@dataclass
class SpeedConfig:
    """Root configuration model matching speed/config.yaml."""

    streaming: StreamingConfig = field(default_factory=StreamingConfig)
    delta: DeltaConfig = field(default_factory=DeltaConfig)
    alerts: AlertsConfig = field(default_factory=AlertsConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    monitoring: MonitoringConfig = field(default_factory=MonitoringConfig)


def _strip_inline_comment(line: str) -> str:
    """Remove YAML comments (# ...) outside single or double quotes."""
    in_single = False
    in_double = False
    for idx, ch in enumerate(line):
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            return line[:idx]
    return line


def _parse_scalar(raw: str) -> Any:
    """Convert a YAML scalar string into bool, int, float, or unquoted str."""
    val = raw.strip()
    if not val or val.lower() in ("null", "~"):
        return None
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
        return val[1:-1]
    lower = val.lower()
    if lower == "true":
        return True
    if lower == "false":
        return False
    try:
        return int(val)
    except ValueError:
        pass
    try:
        return float(val)
    except ValueError:
        return val


def _parse_simple_yaml(text: str) -> dict[str, Any]:
    """Parse YAML using PyYAML if installed, or a zero-dependency 2-level fallback."""
    try:
        import yaml  # type: ignore

        loaded = yaml.safe_load(text)
        return loaded if isinstance(loaded, dict) else {}
    except ImportError:
        pass

    result: dict[str, Any] = {}
    current_section: Optional[str] = None
    for raw_line in text.splitlines():
        cleaned = _strip_inline_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        stripped = cleaned.strip()
        if ":" not in stripped:
            continue
        key, value_part = stripped.split(":", 1)
        key = key.strip()
        value_part = value_part.strip()
        if indent == 0:
            if not value_part:
                current_section = key
                result.setdefault(key, {})
            else:
                current_section = None
                result[key] = _parse_scalar(value_part)
        elif current_section is not None and isinstance(result.get(current_section), dict):
            result[current_section][key] = _parse_scalar(value_part)
    return result


def load_config(path: Optional[Union[str, Path]] = None) -> SpeedConfig:
    """Load Speed Layer configuration from YAML, falling back to dataclass defaults."""
    cfg_path = Path(path) if path is not None else DEFAULT_CONFIG_PATH
    if not cfg_path.exists():
        return SpeedConfig()

    data = _parse_simple_yaml(cfg_path.read_text(encoding="utf-8"))
    s_raw = data.get("streaming") or {}
    d_raw = data.get("delta") or {}
    a_raw = data.get("alerts") or {}
    st_raw = data.get("storage") or {}
    m_raw = data.get("monitoring") or {}

    return SpeedConfig(
        streaming=StreamingConfig(
            watermark_delay=str(s_raw.get("watermark_delay", StreamingConfig.watermark_delay)),
            trigger_interval=str(s_raw.get("trigger_interval", StreamingConfig.trigger_interval)),
            watermark_mode=str(s_raw.get("watermark_mode", StreamingConfig.watermark_mode)),
        ),
        delta=DeltaConfig(
            rebalance_threshold=int(d_raw.get("rebalance_threshold", DeltaConfig.rebalance_threshold)),
            rebalance_ratio=float(d_raw.get("rebalance_ratio", DeltaConfig.rebalance_ratio)),
            max_gap_seconds=int(d_raw.get("max_gap_seconds", DeltaConfig.max_gap_seconds)),
        ),
        alerts=AlertsConfig(
            empty_threshold=int(a_raw.get("empty_threshold", AlertsConfig.empty_threshold)),
            full_threshold=int(a_raw.get("full_threshold", AlertsConfig.full_threshold)),
            consecutive_cycles=int(a_raw.get("consecutive_cycles", AlertsConfig.consecutive_cycles)),
            disconnected_seconds=int(a_raw.get("disconnected_seconds", AlertsConfig.disconnected_seconds)),
            low_battery_threshold=float(a_raw.get("low_battery_threshold", AlertsConfig.low_battery_threshold)),
            virtual_min_typical_bikes=int(
                a_raw.get("virtual_min_typical_bikes", AlertsConfig.virtual_min_typical_bikes)
            ),
            low_battery_range_meters=float(
                a_raw.get("low_battery_range_meters", AlertsConfig.low_battery_range_meters)
            ),
            cooldown_seconds=int(a_raw.get("cooldown_seconds", AlertsConfig.cooldown_seconds)),
            log_path=str(a_raw.get("log_path", AlertsConfig.log_path)),
        ),
        storage=StorageConfig(
            sink=str(st_raw.get("sink") or StorageConfig.sink),
            station_status_rt_ttl_hours=int(
                st_raw.get("station_status_rt_ttl_hours", StorageConfig.station_status_rt_ttl_hours)
            ),
            clickhouse_host=str(st_raw.get("clickhouse_host") or StorageConfig.clickhouse_host),
            clickhouse_port=int(st_raw.get("clickhouse_port", StorageConfig.clickhouse_port)),
            clickhouse_db=str(st_raw.get("clickhouse_db") or StorageConfig.clickhouse_db),
            clickhouse_user=str(st_raw.get("clickhouse_user") or StorageConfig.clickhouse_user),
            clickhouse_password=str(
                st_raw.get("clickhouse_password")
                if st_raw.get("clickhouse_password") is not None
                else StorageConfig.clickhouse_password
            ),
            jsonl_dir=str(st_raw.get("jsonl_dir") or StorageConfig.jsonl_dir),
        ),
        monitoring=MonitoringConfig(
            metrics_log_path=str(m_raw.get("metrics_log_path") or MonitoringConfig.metrics_log_path),
            watchdog_interval_seconds=int(
                m_raw.get("watchdog_interval_seconds", MonitoringConfig.watchdog_interval_seconds)
            ),
        ),
    )
