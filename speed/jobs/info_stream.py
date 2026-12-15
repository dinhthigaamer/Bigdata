"""Spark Structured Streaming runner for gbfs.station_information -> rt_station_info."""
import argparse
import logging

from pyspark.sql import SparkSession

from speed.lib.processing import StatefulStationProcessor
from speed.lib.sinks import BaseSink
from speed.lib.spark.session import configure_trigger, read_kafka_topic
from speed.lib.spark.envelope_parser import (
    dedup_and_watermark_station_info,
    parse_station_info_envelope,
)

log = logging.getLogger("speed.jobs.info_stream")


def start_station_info_stream(
    spark: SparkSession,
    args: argparse.Namespace,
    processor: StatefulStationProcessor,
    sink: BaseSink,
    checkpoint_dir: str,
    trigger_interval: str,
):
    """Start the station_information Structured Streaming query."""
    raw_df = read_kafka_topic(
        spark,
        bootstrap_servers=args.kafka,
        topic=args.info_topic,
        starting_offsets=args.starting_offsets,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
    )
    deduped_df = dedup_and_watermark_station_info(parse_station_info_envelope(raw_df))

    def process_info_batch(batch_df, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [r.asDict(recursive=True) for r in batch_df.collect()]
            if not rows:
                return

            updated = processor.process_station_info_batch(rows, batch_id=batch_id, commit=False)
            sink.write_station_info(updated, batch_id=batch_id)
            processor.commit_station_info_batch(batch_id)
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
        .queryName("job_a_station_info")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(process_info_batch)
    )
    return configure_trigger(writer, args.once, trigger_interval).start()
