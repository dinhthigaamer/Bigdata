"""Job A orchestrator: Kafka -> Spark Streaming -> station_status_rt / weather_latest / ClickHouse."""
import argparse
import logging
import os
import signal
import threading
import time
from typing import Any, Optional

from speed.jobs.cli import parse_args
from speed.jobs.info_stream import start_station_info_stream
from speed.jobs.status_stream import start_station_status_stream
from speed.jobs.weather_stream import start_weather_stream
from speed.lib.config import load_config
from speed.lib.processing import StatefulStationProcessor
from speed.lib.sinks import build_sink
from speed.lib.spark.session import ConsoleBatchMetricsListener, build_spark_session

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logging.getLogger("py4j").setLevel(logging.WARNING)
logging.getLogger("py4j.clientserver").setLevel(logging.WARNING)
logging.getLogger("py4j.java_gateway").setLevel(logging.WARNING)
log = logging.getLogger("speed.job_a_console")


def run(args: argparse.Namespace) -> None:
    """Configure processor/sink and orchestrate the Layer 3 Structured Streaming queries."""
    cfg = load_config(args.config)
    watermark_delay = args.watermark or cfg.streaming.watermark_delay
    trigger_interval = args.trigger or cfg.streaming.trigger_interval
    args.watermark_mode = getattr(args, "watermark_mode", None) or cfg.streaming.watermark_mode
    sink_mode = (getattr(args, "sink", None) or cfg.storage.sink).lower().strip()
    show_table = sink_mode in ("console", "both", "all")

    processor = StatefulStationProcessor(
        config=cfg,
        state_path=os.path.join(args.checkpoint, "station_state.json"),
        alerts_log_path=cfg.alerts.log_path,
        metrics_log_path=cfg.monitoring.metrics_log_path,
    )
    sink = build_sink(
        mode=sink_mode,
        cfg=cfg,
        clickhouse_host=getattr(args, "clickhouse_host", None),
        clickhouse_port=getattr(args, "clickhouse_port", None),
        clickhouse_db=getattr(args, "clickhouse_db", None),
        clickhouse_user=getattr(args, "clickhouse_user", None),
        clickhouse_password=getattr(args, "clickhouse_password", None),
        jsonl_dir=getattr(args, "jsonl_dir", None),
        max_rows=args.num_rows,
    )

    queries: list[Any] = []
    stop_event = threading.Event()
    watchdog_thread: Optional[threading.Thread] = None
    prev_sigint = None
    prev_sigterm = None
    registered_signals = False

    def _request_shutdown(signum, _frame) -> None:
        log.info("Received signal %s; stopping streaming queries cleanly...", signum)
        stop_event.set()
        for q in list(queries):
            try:
                if q.isActive:
                    q.stop()
            except Exception as exc:
                log.warning("Error stopping streaming query during shutdown: %s", exc)

    if threading.current_thread() is threading.main_thread():
        prev_sigint = signal.getsignal(signal.SIGINT)
        prev_sigterm = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGINT, _request_shutdown)
        signal.signal(signal.SIGTERM, _request_shutdown)
        registered_signals = True

    def _silent_watchdog() -> None:
        interval = max(1, int(cfg.monitoring.watchdog_interval_seconds))
        while not stop_event.wait(interval):
            try:
                silent_alerts = processor.scan_silent_stations(commit=False)
                if silent_alerts:
                    sink.write_alerts(silent_alerts)
                    processor.commit_silent_scan()
                    log.warning(
                        "[Watchdog] Emitted %d DISCONNECTED alert(s) while waiting for updates",
                        len(silent_alerts),
                    )
            except Exception as exc:
                log.warning("[Watchdog] Silent station scan error: %s", exc)

    try:
        spark = build_spark_session(shuffle_partitions=args.shuffle_partitions)
        spark.streams.addListener(ConsoleBatchMetricsListener())

        if args.disable_aux_streams:
            status_query = start_station_status_stream(
                spark,
                args,
                processor,
                sink,
                checkpoint_dir=args.checkpoint,
                watermark_delay=watermark_delay,
                trigger_interval=trigger_interval,
                show_table=show_table,
            )
            queries.append(status_query)
            status_query.awaitTermination()
        elif args.once:
            info_query = start_station_info_stream(
                spark,
                args,
                processor,
                sink,
                checkpoint_dir=os.path.join(args.checkpoint, "station_info"),
                trigger_interval=trigger_interval,
            )
            weather_query = start_weather_stream(
                spark,
                args,
                processor,
                sink,
                checkpoint_dir=os.path.join(args.checkpoint, "weather"),
                trigger_interval=trigger_interval,
            )
            queries.extend([info_query, weather_query])
            info_query.awaitTermination()
            weather_query.awaitTermination()

            status_query = start_station_status_stream(
                spark,
                args,
                processor,
                sink,
                checkpoint_dir=os.path.join(args.checkpoint, "station_status"),
                watermark_delay=watermark_delay,
                trigger_interval=trigger_interval,
                show_table=show_table,
            )
            queries.append(status_query)
            status_query.awaitTermination()
        else:
            queries.append(
                start_station_info_stream(
                    spark,
                    args,
                    processor,
                    sink,
                    checkpoint_dir=os.path.join(args.checkpoint, "station_info"),
                    trigger_interval=trigger_interval,
                )
            )
            queries.append(
                start_weather_stream(
                    spark,
                    args,
                    processor,
                    sink,
                    checkpoint_dir=os.path.join(args.checkpoint, "weather"),
                    trigger_interval=trigger_interval,
                )
            )
            queries.append(
                start_station_status_stream(
                    spark,
                    args,
                    processor,
                    sink,
                    checkpoint_dir=os.path.join(args.checkpoint, "station_status"),
                    watermark_delay=watermark_delay,
                    trigger_interval=trigger_interval,
                    show_table=show_table,
                )
            )
            if int(cfg.monitoring.watchdog_interval_seconds) > 0:
                watchdog_thread = threading.Thread(
                    target=_silent_watchdog,
                    name="speed-silent-watchdog",
                    daemon=True,
                )
                watchdog_thread.start()
            spark.streams.awaitAnyTermination()

        # Allow the async Py4J StreamingQueryListener thread to flush the final batch metrics
        time.sleep(0.3)
    finally:
        stop_event.set()
        if watchdog_thread is not None:
            watchdog_thread.join(timeout=2.0)
        for q in list(queries):
            try:
                if q.isActive:
                    q.stop()
            except Exception as exc:
                log.warning("Error stopping query during cleanup: %s", exc)
        if registered_signals:
            signal.signal(signal.SIGINT, prev_sigint)
            signal.signal(signal.SIGTERM, prev_sigterm)
        sink.close()
    

if __name__ == "__main__":
    run(parse_args())
