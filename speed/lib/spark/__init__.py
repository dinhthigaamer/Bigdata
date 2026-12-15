"""Spark Structured Streaming session, Kafka schemas, and Envelope parsers."""
from importlib import import_module
from typing import Any

_EXPORTS: dict[str, str] = {
    "ConsoleBatchMetricsListener": "speed.lib.spark.session",
    "PRELOADED_JARS_DIR": "speed.lib.spark.session",
    "SPARK_KAFKA_PACKAGE": "speed.lib.spark.session",
    "TOPIC_SUBSCRIBE_PATTERNS": "speed.lib.spark.session",
    "build_spark_session": "speed.lib.spark.session",
    "configure_trigger": "speed.lib.spark.session",
    "read_kafka_topic": "speed.lib.spark.session",
    "ENVELOPE_MAJOR_VERSION": "speed.lib.spark.kafka_schemas",
    "STATION_INFO_ENVELOPE_SCHEMA": "speed.lib.spark.kafka_schemas",
    "STATION_INFO_PAYLOAD_SCHEMA": "speed.lib.spark.kafka_schemas",
    "STATION_STATUS_ENVELOPE_SCHEMA": "speed.lib.spark.kafka_schemas",
    "STATION_STATUS_PAYLOAD_SCHEMA": "speed.lib.spark.kafka_schemas",
    "VEHICLE_COUNT_SCHEMA": "speed.lib.spark.kafka_schemas",
    "WEATHER_ENVELOPE_SCHEMA": "speed.lib.spark.kafka_schemas",
    "WEATHER_PAYLOAD_SCHEMA": "speed.lib.spark.kafka_schemas",
    "pydantic_to_spark_struct": "speed.lib.spark.kafka_schemas",
    "dedup_and_watermark_station_info": "speed.lib.spark.envelope_parser",
    "dedup_and_watermark_station_status": "speed.lib.spark.envelope_parser",
    "dedup_and_watermark_weather": "speed.lib.spark.envelope_parser",
    "parse_station_info_envelope": "speed.lib.spark.envelope_parser",
    "parse_station_status_envelope": "speed.lib.spark.envelope_parser",
    "parse_weather_envelope": "speed.lib.spark.envelope_parser",
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    module_name = _EXPORTS.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module = import_module(module_name)
    return getattr(module, name)
