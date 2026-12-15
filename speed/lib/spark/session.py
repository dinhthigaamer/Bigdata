"""Shared SparkSession, Kafka readStream, trigger, and metrics listener utilities."""
import glob
import logging
import os
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQueryListener

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
PRELOADED_JARS_DIR = "/opt/spark-jars"

log = logging.getLogger("speed.spark_utils")


class ConsoleBatchMetricsListener(StreamingQueryListener):
    """Logs micro-batch input, watermark, state, and late-drop counters."""

    def onQueryStarted(self, event) -> None:
        log.info("Streaming query started: id=%s name=%s", event.id, event.name)

    def onQueryProgress(self, event) -> None:
        p = event.progress
        watermark = p.eventTime.get("watermark", "N/A") if p.eventTime else "N/A"
        dropped_late = sum(op.numRowsDroppedByWatermark for op in p.stateOperators)
        state_rows = sum(op.numRowsTotal for op in p.stateOperators)
        state_updated = sum(op.numRowsUpdated for op in p.stateOperators)
        output_rows = (
            max(p.sink.numOutputRows, 0)
            if p.sink and p.sink.numOutputRows is not None
            else 0
        )
        log.info(
            "[Batch #%d] query=%s | input=%d | output=%d | state_total=%d | state_updated=%d | dropped_late=%d | watermark=%s",
            p.batchId,
            p.name or "unnamed",
            p.numInputRows,
            output_rows,
            state_rows,
            state_updated,
            dropped_late,
            watermark,
        )

    def onQueryTerminated(self, event) -> None:
        if event.exception:
            log.error("Streaming query terminated with error: %s", event.exception)
        else:
            log.info("Streaming query terminated cleanly: id=%s", event.id)


def build_spark_session(app_name: str = "job-a-console", shuffle_partitions: int = 4) -> SparkSession:
    """Create a UTC SparkSession configured with the Kafka SQL connector."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    )
    jar_files = sorted(glob.glob(os.path.join(PRELOADED_JARS_DIR, "*.jar")))
    if jar_files:
        builder = builder.config("spark.jars", ",".join(jar_files))
    else:
        builder = builder.config("spark.jars.packages", SPARK_KAFKA_PACKAGE)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


TOPIC_SUBSCRIBE_PATTERNS: dict[str, str] = {
    "gbfs.station_status": r"^(gbfs\.station_status|station\.status)$",
    "station.status": r"^(gbfs\.station_status|station\.status)$",
    "gbfs.station_information": r"^(gbfs\.station_information|station\.info)$",
    "station.info": r"^(gbfs\.station_information|station\.info)$",
    "weather.open_meteo": r"^(weather\.open_meteo|weather)$",
    "weather": r"^(weather\.open_meteo|weather)$",
}


def read_kafka_topic(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: Optional[int] = None,
) -> DataFrame:
    """Build a Kafka readStream DataFrame for a logical or explicit topic name."""
    reader = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
    )
    pattern = TOPIC_SUBSCRIBE_PATTERNS.get(topic)
    if pattern is not None:
        reader = reader.option("subscribePattern", pattern)
    else:
        reader = reader.option("subscribe", topic)
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    return reader.load()


def configure_trigger(writer, once: bool, trigger_interval: str):
    """Apply availableNow or processingTime trigger to a Spark DataStreamWriter."""
    if once:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=trigger_interval)
