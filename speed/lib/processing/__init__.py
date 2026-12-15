"""Stateful processing records, delta/alert rules, and checkpointed processor."""
from speed.lib.processing.delta_and_alerts import ALERT_TITLES, build_telegram_html
from speed.lib.processing.records import (
    CARGO_VEHICLE_TYPE_IDS,
    AlertRecord,
    CycleMetricsRecord,
    DeltaRecord,
    StationInfoRecord,
    StationState,
    StationStatusRtRecord,
    StatusBatchResult,
    WeatherRecord,
)
from speed.lib.processing.stateful_processor import StatefulStationProcessor

__all__ = [
    "ALERT_TITLES",
    "CARGO_VEHICLE_TYPE_IDS",
    "AlertRecord",
    "CycleMetricsRecord",
    "DeltaRecord",
    "StatefulStationProcessor",
    "StationInfoRecord",
    "StationState",
    "StationStatusRtRecord",
    "StatusBatchResult",
    "WeatherRecord",
    "build_telegram_html",
]
