"""Prototype Job A: Read Kafka gbfs.station_status with Spark Structured Streaming,
parse Envelope schema, apply watermark/late-data filtering, deduplicate by
(system_id, station_id, last_reported), and print output to console.
"""
import argparse
import glob
import logging
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener

from common.envelope import (
    StationInfoEnvelope,
    StationStatusEnvelope,
    WeatherEnvelope,
)
from speed.lib.config import load_config
from speed.lib.processor import AlertRecord, DeltaRecord, StatefulStationProcessor
from speed.lib.transforms import (
    VALID_WATERMARK_MODES,
    dedup_and_watermark_station_info,
    dedup_and_watermark_station_status,
    dedup_and_watermark_weather,
    parse_station_info_envelope,
    parse_station_status_envelope,
    parse_weather_envelope,
)

SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
PRELOADED_JARS_DIR = "/opt/spark-jars"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logging.getLogger("py4j").setLevel(logging.WARNING)
logging.getLogger("py4j.clientserver").setLevel(logging.WARNING)
logging.getLogger("py4j.java_gateway").setLevel(logging.WARNING)
log = logging.getLogger("speed.job_a_console")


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
            "[Batch #%d] input=%d | output=%d | state_total=%d | state_updated=%d | dropped_late=%d | watermark=%s",
            p.batchId,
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


def _print_batch_summary(
    deltas: list[DeltaRecord],
    alerts: list[AlertRecord],
    max_rows: int = 50,
) -> None:
    """Print concise tables of station deltas and emitted alerts for this micro-batch."""
    if deltas:
        print(f"--- Station Deltas ({len(deltas)} row(s)) ---")
        for d in deltas[:max_rows]:
            print(
                f"  [{d.system_id}:{d.station_id}] {d.bikes_before}->{d.bikes_after} "
                f"raw={d.raw_delta:+d} rent={d.rent_delta} return={d.return_delta} "
                f"rebalance={d.is_rebalance} gap={d.gap_seconds}s"
            )
    if alerts:
        print(f"--- Station Alerts Emitted ({len(alerts)} alert(s)) ---")
        for a in alerts[:max_rows]:
            state_label = "ACTIVE" if a.is_active == 1 else "RESOLVED"
            print(
                f"  [{state_label}][{a.severity}] {a.alert_type} "
                f"id={a.alert_id} station={a.station_id} at={a.updated_at}"
            )


def _read_kafka_topic(spark: SparkSession, args: argparse.Namespace, topic: str):
    """Build a Kafka readStream DataFrame for a given topic."""
    reader = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.kafka)
        .option("subscribe", topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
    )
    if args.max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
    return reader.load()


def _configure_trigger(writer, once: bool, trigger_interval: str):
    if once:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=trigger_interval)


def _start_station_info_stream(
    spark: SparkSession,
    args: argparse.Namespace,
    processor: StatefulStationProcessor,
    checkpoint_dir: str,
    trigger_interval: str,
):
    raw_df = _read_kafka_topic(spark, args, args.info_topic)
    deduped_df = dedup_and_watermark_station_info(parse_station_info_envelope(raw_df))

    def process_info_batch(batch_df, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [r.asDict(recursive=True) for r in batch_df.collect()]
            if not rows:
                return
            updated = processor.process_station_info_batch(rows, batch_id=batch_id)
            log.info(
                "[Info Batch #%d] rows=%d | stations_cached=%d",
                batch_id,
                len(updated),
                len(processor.station_info),
            )
        finally:
            batch_df.unpersist()

    writer = (
        deduped_df.writeStream
        .queryName("job_a_station_info_console")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(process_info_batch)
    )
    return _configure_trigger(writer, args.once, trigger_interval).start()


def _start_weather_stream(
    spark: SparkSession,
    args: argparse.Namespace,
    processor: StatefulStationProcessor,
    checkpoint_dir: str,
    trigger_interval: str,
):
    raw_df = _read_kafka_topic(spark, args, args.weather_topic)
    deduped_df = dedup_and_watermark_weather(parse_weather_envelope(raw_df, observed_only=True))

    def process_weather_batch(batch_df, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [r.asDict(recursive=True) for r in batch_df.collect()]
            if not rows:
                return
            updated = processor.process_weather_batch(rows, batch_id=batch_id)
            log.info(
                "[Weather Batch #%d] observed_updated=%d | locations=%d",
                batch_id,
                len(updated),
                len(processor.weather_latest),
            )
            if updated:
                print(f"--- Weather Latest ({len(updated)} location(s)) ---")
                for w in updated[:args.num_rows]:
                    print(
                        f"  [{w.location_id}] at={w.observed_at} "
                        f"temp={w.temperature_2m}C rain={w.rain}mm wind={w.wind_speed_10m}"
                    )
        finally:
            batch_df.unpersist()

    writer = (
        deduped_df.writeStream
        .queryName("job_a_weather_console")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(process_weather_batch)
    )
    return _configure_trigger(writer, args.once, trigger_interval).start()


def _start_station_status_stream(
    spark: SparkSession,
    args: argparse.Namespace,
    processor: StatefulStationProcessor,
    checkpoint_dir: str,
    watermark_delay: str,
    trigger_interval: str,
):
    raw_df = _read_kafka_topic(spark, args, args.topic)
    parsed_df = parse_station_status_envelope(raw_df)
    deduped_df = dedup_and_watermark_station_status(
        parsed_df,
        watermark_delay=watermark_delay,
        watermark_mode=args.watermark_mode,
    )

    display_col_names = [
        "system_id",
        "station_id",
        "last_reported",
        "snapshot_ts",
        "event_ts",
        "num_bikes_available",
        "num_ebikes_available",
        "num_docks_available",
        "is_renting",
        "is_returning",
        "kafka_partition",
        "kafka_offset",
    ]

    def process_micro_batch(batch_df, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [r.asDict(recursive=True) for r in batch_df.collect()]
            if not rows:
                return

            cols = [c for c in display_col_names if c in batch_df.columns]
            batch_df.select(*cols).show(args.num_rows, truncate=False)

            deltas, alerts = processor.process_batch(rows, batch_id=batch_id)
            rebalance_count = sum(1 for d in deltas if d.is_rebalance == 1)
            log.info(
                "[Batch #%d] status_out=%d | deltas=%d (rebalance=%d) | alerts_emitted=%d",
                batch_id,
                len(rows),
                len(deltas),
                rebalance_count,
                len(alerts),
            )
            _print_batch_summary(deltas, alerts, max_rows=args.num_rows)
        finally:
            batch_df.unpersist()

    writer = (
        deduped_df.writeStream
        .queryName("job_a_station_status_console")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(process_micro_batch)
    )
    return _configure_trigger(writer, args.once, trigger_interval).start()


def run(args: argparse.Namespace) -> None:
    cfg = load_config(args.config)
    watermark_delay = args.watermark or cfg.streaming.watermark_delay
    trigger_interval = args.trigger or cfg.streaming.trigger_interval

    processor = StatefulStationProcessor(
        config=cfg,
        state_path=os.path.join(args.checkpoint, "station_state.json"),
        alerts_log_path=cfg.alerts.log_path,
    )

    spark = build_spark_session(shuffle_partitions=args.shuffle_partitions)
    spark.streams.addListener(ConsoleBatchMetricsListener())

    if args.disable_aux_streams:
        status_query = _start_station_status_stream(
            spark,
            args,
            processor,
            checkpoint_dir=args.checkpoint,
            watermark_delay=watermark_delay,
            trigger_interval=trigger_interval,
        )
        status_query.awaitTermination()
    elif args.once:
        info_query = _start_station_info_stream(
            spark,
            args,
            processor,
            checkpoint_dir=os.path.join(args.checkpoint, "station_info"),
            trigger_interval=trigger_interval,
        )
        weather_query = _start_weather_stream(
            spark,
            args,
            processor,
            checkpoint_dir=os.path.join(args.checkpoint, "weather"),
            trigger_interval=trigger_interval,
        )
        info_query.awaitTermination()
        weather_query.awaitTermination()

        status_query = _start_station_status_stream(
            spark,
            args,
            processor,
            checkpoint_dir=os.path.join(args.checkpoint, "station_status"),
            watermark_delay=watermark_delay,
            trigger_interval=trigger_interval,
        )
        status_query.awaitTermination()
    else:
        _start_station_info_stream(
            spark,
            args,
            processor,
            checkpoint_dir=os.path.join(args.checkpoint, "station_info"),
            trigger_interval=trigger_interval,
        )
        _start_weather_stream(
            spark,
            args,
            processor,
            checkpoint_dir=os.path.join(args.checkpoint, "weather"),
            trigger_interval=trigger_interval,
        )
        _start_station_status_stream(
            spark,
            args,
            processor,
            checkpoint_dir=os.path.join(args.checkpoint, "station_status"),
            watermark_delay=watermark_delay,
            trigger_interval=trigger_interval,
        )
        spark.streams.awaitAnyTermination()

    # Allow the async Py4J StreamingQueryListener thread to flush the final batch metrics
    time.sleep(0.3)


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Prototype Job A: Kafka -> Spark Streaming -> Console/Alerts")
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
        default="last_reported",
        choices=list(VALID_WATERMARK_MODES),
        help="Column driving watermark ('last_reported' or 'snapshot_ts')",
    )
    ap.add_argument("--trigger", default=None, help="Micro-batch processingTime trigger (default: from speed/config.yaml)")
    ap.add_argument("--max-offsets-per-trigger", type=int, default=None, help="Optional maxOffsetsPerTrigger")
    ap.add_argument("--checkpoint", default="checkpoints/job_a_console", help="Spark checkpoint directory")
    ap.add_argument("--shuffle-partitions", type=int, default=4, help="spark.sql.shuffle.partitions")
    ap.add_argument("--num-rows", type=int, default=50, help="Max rows printed per micro-batch")
    ap.add_argument("--once", action="store_true", help="Process all available data and stop (availableNow=True)")
    return ap.parse_args()


if __name__ == "__main__":
    run(parse_args())
