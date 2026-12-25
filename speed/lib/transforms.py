"""Spark Structured Streaming transformations for Layer 3 (Speed Layer)."""
from typing import Union

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from speed.lib.config import VALID_WATERMARK_MODES
from speed.lib.schemas import (
    ENVELOPE_MAJOR_VERSION,
    STATION_INFO_ENVELOPE_SCHEMA,
    STATION_STATUS_ENVELOPE_SCHEMA,
    WEATHER_ENVELOPE_SCHEMA,
)


def _parse_envelope_base(
    raw_df: DataFrame,
    schema,
    record_types: Union[str, tuple[str, ...]],
) -> tuple[DataFrame, bool]:
    """Decode Kafka envelope JSON and filter by major schema_version and record_type."""
    allowed_types = (record_types,) if isinstance(record_types, str) else tuple(record_types)
    select_exprs = [F.from_json(F.col("value").cast("string"), schema).alias("env")]
    has_kafka_meta = {"partition", "offset"}.issubset(raw_df.columns)
    if has_kafka_meta:
        select_exprs.extend([
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        ])

    valid = raw_df.select(*select_exprs).filter(
        F.col("env").isNotNull()
        & (F.split(F.col("env.schema_version"), r"\.")[0] == F.lit(ENVELOPE_MAJOR_VERSION))
        & F.col("env.record_type").isin(*allowed_types)
    )
    return valid, has_kafka_meta


def parse_station_status_envelope(raw_df: DataFrame) -> DataFrame:
    """Parse Envelope-wrapped StationStatus JSON messages from Kafka into flat UTC columns."""
    valid, has_kafka_meta = _parse_envelope_base(
        raw_df, STATION_STATUS_ENVELOPE_SCHEMA, ("station_status", "station.status")
    )
    valid = valid.filter(F.col("env.payload.station_id").isNotNull())

    cols = [
        F.col("env.schema_version").alias("schema_version"),
        F.col("env.record_type").alias("record_type"),
        F.col("env.payload.system_id").alias("system_id"),
        F.col("env.payload.station_id").alias("station_id"),
        F.to_timestamp(F.col("env.payload.snapshot_ts")).alias("snapshot_ts"),
        F.to_timestamp(F.col("env.payload.last_reported")).alias("last_reported"),
        F.coalesce(
            F.to_timestamp(F.col("env.payload.ingest_ts")),
            F.to_timestamp(F.col("env.fetched_at")),
            F.to_timestamp(F.col("env.payload.snapshot_ts")),
        ).alias("ingest_ts"),
        F.to_timestamp(F.col("env.fetched_at")).alias("fetched_at"),
        F.col("env.payload.num_bikes_available").alias("num_bikes_available"),
        F.col("env.payload.num_bikes_disabled").alias("num_bikes_disabled"),
        F.col("env.payload.num_docks_available").alias("num_docks_available"),
        F.col("env.payload.num_docks_disabled").alias("num_docks_disabled"),
        F.col("env.payload.num_ebikes_available").alias("num_ebikes_available"),
        F.col("env.payload.operator").alias("operator"),
        F.col("env.payload.h3_cell").alias("h3_cell"),
        F.col("env.payload.is_virtual").alias("is_virtual"),
        F.col("env.payload.low_battery_count").alias("low_battery_count"),
        F.col("env.payload.low_battery_ratio").alias("low_battery_ratio"),
        F.col("env.payload.is_installed").alias("is_installed"),
        F.col("env.payload.is_renting").alias("is_renting"),
        F.col("env.payload.is_returning").alias("is_returning"),
        F.col("env.payload.vehicle_types_available").alias("vehicle_types_available"),
        F.col("env.payload.extra").alias("extra"),
        F.col("env.payload.source_version").alias("source_version"),
    ]
    if has_kafka_meta:
        cols.extend([F.col("kafka_partition"), F.col("kafka_offset")])

    return valid.select(*cols)


def dedup_and_watermark_station_status(
    parsed_df: DataFrame,
    watermark_delay: str = "10 minutes",
    watermark_mode: str = "last_reported",
) -> DataFrame:
    """Apply watermark for late-data handling and deduplicate by (system_id, station_id, last_reported).

    When ``last_reported`` is null, ``snapshot_ts`` is used as fallback event timestamp
    so records still advance and respect the streaming watermark.
    """
    if watermark_mode not in VALID_WATERMARK_MODES:
        raise ValueError(
            f"Unsupported watermark_mode={watermark_mode!r}. Expected one of {VALID_WATERMARK_MODES}."
        )

    # Coalesce handles stations with null last_reported (observed in Citi Bike & Bixi feeds)
    with_event_ts = parsed_df.withColumn(
        "event_ts",
        F.coalesce(F.col("last_reported"), F.col("snapshot_ts")),
    )

    if watermark_mode == "last_reported":
        return (
            with_event_ts
            .withWatermark("event_ts", watermark_delay)
            .dropDuplicates(["system_id", "station_id", "event_ts"])
        )

    return (
        with_event_ts
        .withWatermark("snapshot_ts", watermark_delay)
        .dropDuplicates(["system_id", "station_id", "snapshot_ts"])
    )


def parse_station_info_envelope(raw_df: DataFrame) -> DataFrame:
    """Parse Envelope-wrapped StationInfo JSON messages from Kafka into flat UTC columns."""
    valid, has_kafka_meta = _parse_envelope_base(
        raw_df, STATION_INFO_ENVELOPE_SCHEMA, ("station_information", "station.info")
    )
    valid = valid.filter(
        F.col("env.payload.station_id").isNotNull() & F.col("env.payload.name").isNotNull()
    )

    cols = [
        F.col("env.schema_version").alias("schema_version"),
        F.col("env.record_type").alias("record_type"),
        F.col("env.payload.system_id").alias("system_id"),
        F.col("env.payload.station_id").alias("station_id"),
        F.col("env.payload.name").alias("name"),
        F.col("env.payload.short_name").alias("short_name"),
        F.col("env.payload.lat").alias("lat"),
        F.col("env.payload.lon").alias("lon"),
        F.col("env.payload.capacity").alias("capacity"),
        F.col("env.payload.region_id").alias("region_id"),
        F.col("env.payload.operator").alias("operator"),
        F.col("env.payload.h3_cell").alias("h3_cell"),
        F.col("env.payload.is_virtual").alias("is_virtual"),
        F.col("env.payload.is_charging").alias("is_charging"),
        F.col("env.payload.extra").alias("extra"),
        F.col("env.payload.source_version").alias("source_version"),
        F.to_timestamp(F.col("env.payload.updated_at")).alias("updated_at"),
        F.to_timestamp(F.col("env.fetched_at")).alias("fetched_at"),
        F.coalesce(
            F.to_timestamp(F.col("env.fetched_at")),
            F.to_timestamp(F.col("env.payload.updated_at")),
        ).alias("ingest_ts"),
    ]
    if has_kafka_meta:
        cols.extend([F.col("kafka_partition"), F.col("kafka_offset")])

    return valid.select(*cols)


def dedup_and_watermark_station_info(
    parsed_df: DataFrame,
    watermark_delay: str = "1 hour",
) -> DataFrame:
    """Apply watermark and deduplicate station_information by (system_id, station_id, event_ts)."""
    with_event_ts = parsed_df.withColumn(
        "event_ts",
        F.coalesce(F.col("updated_at"), F.col("fetched_at")),
    )
    return (
        with_event_ts
        .withWatermark("event_ts", watermark_delay)
        .dropDuplicates(["system_id", "station_id", "event_ts"])
    )


def parse_weather_envelope(raw_df: DataFrame, observed_only: bool = True) -> DataFrame:
    """Parse Envelope-wrapped WeatherMessage JSON messages from Kafka into flat UTC columns."""
    valid, has_kafka_meta = _parse_envelope_base(
        raw_df, WEATHER_ENVELOPE_SCHEMA, ("weather_message", "weather")
    )
    valid = valid.filter(F.col("env.payload.location_id").isNotNull())
    if observed_only:
        valid = valid.filter(F.col("env.payload.data_type") == F.lit("observed"))

    cols = [
        F.col("env.schema_version").alias("schema_version"),
        F.col("env.record_type").alias("record_type"),
        F.col("env.system_id").alias("system_id"),
        F.col("env.payload.location_id").alias("location_id"),
        F.col("env.payload.latitude").alias("latitude"),
        F.col("env.payload.longitude").alias("longitude"),
        F.to_timestamp(F.col("env.payload.time")).alias("observed_at"),
        F.to_timestamp(F.col("env.payload.fetch_time")).alias("fetch_time"),
        F.to_timestamp(F.col("env.fetched_at")).alias("fetched_at"),
        F.coalesce(
            F.to_timestamp(F.col("env.payload.fetch_time")),
            F.to_timestamp(F.col("env.fetched_at")),
        ).alias("ingest_ts"),
        F.col("env.payload.data_type").alias("data_type"),
        F.col("env.payload.source").alias("source"),
        F.col("env.payload.interval").alias("interval"),
        F.col("env.payload.temperature_2m").alias("temperature_2m"),
        F.col("env.payload.relative_humidity_2m").alias("relative_humidity_2m"),
        F.col("env.payload.precipitation").alias("precipitation"),
        F.col("env.payload.rain").alias("rain"),
        F.col("env.payload.snowfall").alias("snowfall"),
        F.col("env.payload.wind_speed_10m").alias("wind_speed_10m"),
        F.col("env.payload.wind_direction_10m").alias("wind_direction_10m"),
        F.col("env.payload.wind_gusts_10m").alias("wind_gusts_10m"),
        F.col("env.payload.visibility").alias("visibility"),
        F.col("env.payload.weather_code").alias("weather_code"),
    ]
    if has_kafka_meta:
        cols.extend([F.col("kafka_partition"), F.col("kafka_offset")])

    return valid.select(*cols)


def dedup_and_watermark_weather(
    parsed_df: DataFrame,
    watermark_delay: str = "1 hour",
) -> DataFrame:
    """Apply watermark and deduplicate weather messages by (location_id, event_ts)."""
    with_event_ts = parsed_df.withColumn(
        "event_ts",
        F.coalesce(F.col("observed_at"), F.col("fetch_time"), F.col("fetched_at")),
    )
    return (
        with_event_ts
        .withWatermark("event_ts", watermark_delay)
        .dropDuplicates(["location_id", "event_ts"])
    )
