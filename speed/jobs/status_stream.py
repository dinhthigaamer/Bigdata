"""Spark Structured Streaming runner for gbfs.station_status -> station_status_rt / deltas / alerts."""
import argparse
import logging

from pyspark.sql import SparkSession

from speed.lib.processing import StatefulStationProcessor
from speed.lib.sinks import BaseSink
from speed.lib.spark.session import configure_trigger, read_kafka_topic
from speed.lib.spark.envelope_parser import (
    dedup_and_watermark_station_status,
    parse_station_status_envelope,
)

log = logging.getLogger("speed.jobs.status_stream")

DISPLAY_COL_NAMES = [
    "system_id",
    "station_id",
    "last_reported",
    "snapshot_ts",
    "event_ts",
    "ingest_ts",
    "num_bikes_available",
    "num_ebikes_available",
    "num_docks_available",
    "is_renting",
    "is_returning",
    "kafka_partition",
    "kafka_offset",
]


def start_station_status_stream(
    spark: SparkSession,
    args: argparse.Namespace,
    processor: StatefulStationProcessor,
    sink: BaseSink,
    checkpoint_dir: str,
    watermark_delay: str,
    trigger_interval: str,
    show_table: bool = True,
):
    """Start the station_status Structured Streaming query."""
    raw_df = read_kafka_topic(
        spark,
        bootstrap_servers=args.kafka,
        topic=args.topic,
        starting_offsets=args.starting_offsets,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
    )
    parsed_df = parse_station_status_envelope(raw_df)
    deduped_df = dedup_and_watermark_station_status(
        parsed_df,
        watermark_delay=watermark_delay,
        watermark_mode=args.watermark_mode,
    )

    def process_micro_batch(batch_df, batch_id: int) -> None:
        batch_df.persist()
        try:
            rows = [r.asDict(recursive=True) for r in batch_df.collect()]
            if not rows:
                return

            if show_table:
                cols = [c for c in DISPLAY_COL_NAMES if c in batch_df.columns]
                batch_df.select(*cols).show(args.num_rows, truncate=False)

            result = processor.process_status_batch(rows, batch_id=batch_id, commit=False)
            if result.metrics is None:
                log.info(
                    "[Batch #%d] replay skipped (already committed <= %s)",
                    batch_id,
                    processor.last_batch_id,
                )
                return

            status_stats = sink.write_station_status_rt(result.status_rt, batch_id=batch_id)
            sink.write_deltas(result.deltas, batch_id=batch_id)
            sink.write_alerts(result.alerts, batch_id=batch_id)
            processor.commit_status_batch(batch_id)
            metrics = processor.record_metrics(result.metrics, latency_stats=status_stats)

            rebalance_count = metrics.rebalance_filtered if metrics is not None else 0
            latency_note = (
                f" | e2e_p50={status_stats.p50_ms}ms p95={status_stats.p95_ms}ms"
                if status_stats is not None
                else ""
            )
            log.info(
                "[Batch #%d] status_out=%d | status_rt=%d | deltas=%d (rebalance=%d) | alerts_emitted=%d | missing_dropped=%d | dup_stale=%d%s",
                batch_id,
                len(rows),
                len(result.status_rt),
                len(result.deltas),
                rebalance_count,
                len(result.alerts),
                result.missing_data_dropped,
                result.dup_or_stale_skipped,
                latency_note,
            )
        finally:
            batch_df.unpersist()

    writer = (
        deduped_df.writeStream
        .queryName("job_a_station_status")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .foreachBatch(process_micro_batch)
    )
    return configure_trigger(writer, args.once, trigger_interval).start()
