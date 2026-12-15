"""Spark Structured Streaming runner for weather.open_meteo -> weather_latest."""
import argparse
import logging

from pyspark.sql import SparkSession

from speed.lib.processing import StatefulStationProcessor
from speed.lib.sinks import BaseSink
from speed.lib.spark.session import configure_trigger, read_kafka_topic
from speed.lib.spark.envelope_parser import (
    dedup_and_watermark_weather,
    parse_weather_envelope,
)

log = logging.getLogger("speed.jobs.weather_stream")


def start_weather_stream(
    spark: SparkSession,
    args: argparse.Namespace,
    processor: StatefulStationProcessor,
    sink: BaseSink,
    checkpoint_dir: str,
    trigger_interval: str,
):
    """Start the observed Open-Meteo weather Structured Streaming query."""
    raw_df = read_kafka_topic(
        spark,
        bootstrap_servers=args.kafka,
        topic=args.weather_topic,
        starting_offsets=args.starting_offsets,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
    )
    deduped_df = dedup_and_watermark_weather(parse_weather_envelope(raw_df, observed_only=True))

    def process_weather_batch(batch_df, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [r.asDict(recursive=True) for r in batch_df.collect()]
            if not rows:
                return

            updated = processor.process_weather_batch(rows, batch_id=batch_id, commit=False)
            stats = sink.write_weather_latest(updated, batch_id=batch_id)
            processor.commit_weather_batch(batch_id)
            latency_note = (
                f" | e2e_p50={stats.p50_ms}ms p95={stats.p95_ms}ms"
                if stats is not None
                else ""
            )
            log.info(
                "[Weather Batch #%d] observed_updated=%d | locations=%d%s",
                batch_id,
                len(updated),
                len(processor.weather_latest),
                latency_note,
            )
        finally:
            batch_df.unpersist()

    writer = (
        deduped_df.writeStream
        .queryName("job_a_weather")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(process_weather_batch)
    )
    return configure_trigger(writer, args.once, trigger_interval).start()
