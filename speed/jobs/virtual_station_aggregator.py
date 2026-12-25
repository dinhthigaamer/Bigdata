"""Lightweight Kafka consumer/producer job aggregating vehicle.status into H3 virtual stations."""
import argparse
from collections import defaultdict
import json
import logging
import os
from pathlib import Path
import signal
import sys
from typing import Optional

from speed.lib.virtual_station import VirtualStationAggregator

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("speed.jobs.virtual_station_aggregator")


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Aggregate dockless vehicle.status messages into H3 virtual stations."
    )
    parser.add_argument(
        "--kafka",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers.",
    )
    parser.add_argument(
        "--input-topic",
        default="vehicle.status",
        help="Input Kafka topic containing FreeBikeStatusEnvelope messages.",
    )
    parser.add_argument(
        "--status-topic",
        default="station.status",
        help="Output Kafka topic for virtual StationStatusEnvelope messages.",
    )
    parser.add_argument(
        "--info-topic",
        default="station.info",
        help="Output Kafka topic for virtual StationInfoEnvelope messages.",
    )
    parser.add_argument(
        "--group-id",
        default="gbfs-virtual-station-aggregator",
        help="Kafka consumer group ID.",
    )
    parser.add_argument(
        "--state",
        default="checkpoints/virtual_station_state.json",
        help="Path to atomic JSON state file.",
    )
    parser.add_argument(
        "--quiet-seconds",
        type=float,
        default=float(os.getenv("VSA_QUIET_SECONDS", "5.0")),
        help="Quiet window in seconds before flushing a snapshot.",
    )
    parser.add_argument(
        "--max-wait-seconds",
        type=float,
        default=float(os.getenv("VSA_MAX_WAIT_SECONDS", "20.0")),
        help="Maximum wait in seconds before flushing a snapshot.",
    )
    parser.add_argument(
        "--min-count-ratio",
        type=float,
        default=float(os.getenv("VSA_MIN_COUNT_RATIO", "0.5")),
        help="Minimum ratio vs rolling median before anomaly guard aborts.",
    )
    parser.add_argument(
        "--starting-offsets",
        choices=("earliest", "latest"),
        default="latest",
        help="Kafka auto.offset.reset policy.",
    )
    parser.add_argument(
        "--jsonl-in",
        default=None,
        help="Optional input JSONL file for offline testing without Kafka.",
    )
    parser.add_argument(
        "--jsonl-out-dir",
        default="out",
        help="Output directory for --jsonl-in mode.",
    )
    return parser.parse_args(argv)


def run_jsonl_mode(args: argparse.Namespace, aggregator: VirtualStationAggregator) -> int:
    """Process an offline JSONL file of FreeBikeStatusEnvelope records."""
    in_path = Path(args.jsonl_in)
    out_dir = Path(args.jsonl_out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    ingested = 0
    with in_path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            stripped = raw_line.strip()
            if not stripped:
                continue
            try:
                env_dict = json.loads(stripped)
            except json.JSONDecodeError as exc:
                log.warning("Skipping invalid JSON at %s:%d (%s)", in_path, line_no, exc)
                continue
            if aggregator.ingest_vehicle_envelope(env_dict, now_mono=0.0):
                ingested += 1

    statuses, infos = aggregator.flush_ready(force=True)
    status_by_sys: dict[str, list[str]] = defaultdict(list)
    info_by_sys: dict[str, list[str]] = defaultdict(list)
    for env in statuses:
        status_by_sys[env.system_id].append(env.model_dump_json())
    for env in infos:
        info_by_sys[env.system_id].append(env.model_dump_json())

    for sys_id, lines in status_by_sys.items():
        (out_dir / f"station.status.{sys_id}.jsonl").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )
    for sys_id, lines in info_by_sys.items():
        (out_dir / f"station.info.{sys_id}.jsonl").write_text(
            "\n".join(lines) + "\n", encoding="utf-8"
        )

    aggregator.save_state()
    log.info(
        "JSONL mode complete: ingested=%d status_emitted=%d info_emitted=%d out_dir=%s",
        ingested,
        len(statuses),
        len(infos),
        out_dir,
    )
    return 0


def _produce_with_retry(producer, topic: str, key: bytes, value: bytes) -> None:
    while True:
        try:
            producer.produce(topic=topic, key=key, value=value)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.5)


def _emit_and_commit(
    producer,
    consumer,
    aggregator: VirtualStationAggregator,
    statuses,
    infos,
    status_topic: str,
    info_topic: str,
) -> None:
    if not statuses and not infos:
        return

    for env in infos:
        kafka_key = env.payload.station_id if env.payload.is_virtual else env.key()
        _produce_with_retry(
            producer,
            info_topic,
            kafka_key.encode("utf-8"),
            env.model_dump_json().encode("utf-8"),
        )
    for env in statuses:
        kafka_key = env.payload.station_id if env.payload.is_virtual else env.key()
        _produce_with_retry(
            producer,
            status_topic,
            kafka_key.encode("utf-8"),
            env.model_dump_json().encode("utf-8"),
        )

    remaining = producer.flush(10.0)
    if remaining > 0:
        raise RuntimeError(f"Kafka producer flush timed out with {remaining} messages remaining")

    aggregator.save_state()
    try:
        consumer.commit(asynchronous=False)
    except Exception as exc:
        log.warning("Consumer commit skipped or failed: %s", exc)


def run_kafka_mode(args: argparse.Namespace, aggregator: VirtualStationAggregator) -> int:
    """Run continuous Kafka consumer/producer loop."""
    from confluent_kafka import Consumer, KafkaError, Producer

    consumer = Consumer(
        {
            "bootstrap.servers": args.kafka,
            "group.id": args.group_id,
            "auto.offset.reset": args.starting_offsets,
            "enable.auto.commit": False,
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": args.kafka,
            "compression.type": "lz4",
            "linger.ms": 50,
        }
    )

    running = True

    def _stop_handler(signum, _frame):
        nonlocal running
        log.info("Received signal %s; shutting down virtual_station_aggregator...", signum)
        running = False

    signal.signal(signal.SIGINT, _stop_handler)
    signal.signal(signal.SIGTERM, _stop_handler)

    consumer.subscribe([args.input_topic])
    log.info(
        "Subscribed to %s (group=%s, kafka=%s, quiet=%.1fs, max_wait=%.1fs)",
        args.input_topic,
        args.group_id,
        args.kafka,
        args.quiet_seconds,
        args.max_wait_seconds,
    )

    try:
        while running:
            msg = consumer.poll(0.5)
            if msg is not None:
                err = msg.error()
                if err is not None:
                    if err.code() != KafkaError._PARTITION_EOF:
                        log.error("Kafka consumer error: %s", err)
                else:
                    try:
                        env_dict = json.loads(msg.value())
                        aggregator.ingest_vehicle_envelope(env_dict)
                    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                        log.warning("Skipping malformed Kafka message: %s", exc)

            statuses, infos = aggregator.flush_ready(
                quiet_s=args.quiet_seconds,
                max_wait_s=args.max_wait_seconds,
            )
            if statuses or infos:
                _emit_and_commit(
                    producer,
                    consumer,
                    aggregator,
                    statuses,
                    infos,
                    args.status_topic,
                    args.info_topic,
                )
    finally:
        try:
            statuses, infos = aggregator.flush_ready(force=True)
            if statuses or infos:
                _emit_and_commit(
                    producer,
                    consumer,
                    aggregator,
                    statuses,
                    infos,
                    args.status_topic,
                    args.info_topic,
                )
        except Exception as exc:
            log.error("Error during shutdown flush: %s", exc)
        consumer.close()

    return 0


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    aggregator = VirtualStationAggregator(
        state_path=Path(args.state),
        min_count_ratio=args.min_count_ratio,
    )
    if args.jsonl_in:
        return run_jsonl_mode(args, aggregator)
    return run_kafka_mode(args, aggregator)


if __name__ == "__main__":
    sys.exit(main())
