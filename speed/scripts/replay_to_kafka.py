"""Replay mock JSONL files or deterministic dedup/late-data test events to Kafka."""
import argparse
import glob
import json
import os
import time
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Producer

from common.envelope import (
    StationInfoEnvelope,
    StationStatusEnvelope,
    WeatherEnvelope,
    parse_envelope,
)
from common.schemas.station_info import StationInfo
from common.schemas.station_status import StationStatus
from common.schemas.weather import WeatherMessage


def _build_test_events() -> list[StationStatusEnvelope]:
    """Create 5 deterministic Envelope events (for --max-offsets-per-trigger 2):
      Batch 0:
        1. 10:00:00Z -> valid (accepted)
        2. 10:20:00Z -> valid, advances watermark toward 10:10:00Z (accepted)
      Batch 1:
        3. 10:20:00Z -> duplicate of (velobixi, 1, 10:20:00Z) (dropped by dropDuplicates)
        4. 10:21:00Z -> valid, commits watermark >= 10:10:00Z for Batch 2 (accepted)
      Batch 2:
        5. 10:05:00Z -> late (< watermark 10:11:00Z) (dropped by watermark: dropped_late=1)
    """
    feed_meta = {"version": "2.2", "last_updated": 1763223600, "ttl": 10}
    samples = [
        ("2026-11-15T10:00:00Z", "2026-11-15T10:00:05Z", 10, 5),
        ("2026-11-15T10:20:00Z", "2026-11-15T10:20:05Z", 8, 7),
        ("2026-11-15T10:20:00Z", "2026-11-15T10:20:10Z", 8, 7),
        ("2026-11-15T10:21:00Z", "2026-11-15T10:21:05Z", 7, 8),
        ("2026-11-15T10:05:00Z", "2026-11-15T10:22:00Z", 9, 6),
    ]
    out: list[StationStatusEnvelope] = []
    for lr_iso, snap_iso, bikes, docks in samples:
        lr = datetime.fromisoformat(lr_iso.replace("Z", "+00:00"))
        snap = datetime.fromisoformat(snap_iso.replace("Z", "+00:00"))
        status = StationStatus(
            system_id="velobixi",
            station_id="1",
            snapshot_ts=snap,
            last_reported=lr,
            num_bikes_available=bikes,
            num_docks_available=docks,
            is_installed=True,
            is_renting=True,
            is_returning=True,
            source_version="2.2",
            ingest_ts=datetime.now(timezone.utc),
        )
        out.append(StationStatusEnvelope.build(feed_meta, status))
    return out


def _build_delta_alert_events() -> list[tuple[str, StationStatusEnvelope]]:
    """Create deterministic scenarios for ΔBikes, truck rebalance filter, EMPTY 3-cycle, and 15m cooldown."""
    feed_meta = {"version": "2.2", "last_updated": 1763223600, "ttl": 10}
    specs = [
        ("ST1_INIT (20 bikes)", "1", "2026-11-15T10:00:00Z", "2026-11-15T10:00:05Z", 20, 3),
        ("ST2_INIT (4 bikes)", "2", "2026-11-15T10:00:30Z", "2026-11-15T10:00:35Z", 4, 26),
        ("ST1_TRUCK_PICKUP (-10 / 50%)", "1", "2026-11-15T10:01:00Z", "2026-11-15T10:01:05Z", 10, 13),
        ("ST2_TRUCK_DROP (+18 > 15)", "2", "2026-11-15T10:01:30Z", "2026-11-15T10:01:35Z", 22, 8),
        ("ST1_RENT (-2)", "1", "2026-11-15T10:02:00Z", "2026-11-15T10:02:05Z", 8, 15),
        ("ST1_RETURN (+3)", "1", "2026-11-15T10:03:00Z", "2026-11-15T10:03:05Z", 11, 12),
        ("ST1_EMPTY_1 (2 bikes)", "1", "2026-11-15T10:04:00Z", "2026-11-15T10:04:05Z", 2, 21),
        ("ST1_EMPTY_2 (1 bike)", "1", "2026-11-15T10:05:00Z", "2026-11-15T10:05:05Z", 1, 22),
        ("ST1_EMPTY_3_ALERT (0 bikes)", "1", "2026-11-15T10:06:00Z", "2026-11-15T10:06:05Z", 0, 23),
        ("ST1_COOLDOWN_SUPPRESSED (+1m)", "1", "2026-11-15T10:07:00Z", "2026-11-15T10:07:05Z", 0, 23),
        ("ST1_COOLDOWN_EXPIRED (+16m)", "1", "2026-11-15T10:22:00Z", "2026-11-15T10:22:05Z", 0, 23),
    ]
    out: list[tuple[str, StationStatusEnvelope]] = []
    for label, station_id, lr_iso, snap_iso, bikes, docks in specs:
        lr = datetime.fromisoformat(lr_iso.replace("Z", "+00:00"))
        snap = datetime.fromisoformat(snap_iso.replace("Z", "+00:00"))
        status = StationStatus(
            system_id="velobixi",
            station_id=station_id,
            snapshot_ts=snap,
            last_reported=lr,
            num_bikes_available=bikes,
            num_docks_available=docks,
            is_installed=True,
            is_renting=True,
            is_returning=True,
            source_version="2.2",
            ingest_ts=datetime.now(timezone.utc),
        )
        out.append((label, StationStatusEnvelope.build(feed_meta, status)))
    return out


def _build_aux_delta_alert_events(
    live_ingest_ts: bool = False,
) -> tuple[list[StationInfoEnvelope], list[WeatherEnvelope]]:
    """Create matching station_information and observed weather envelopes for scenario runs."""
    feed_meta = {"version": "2.2", "last_updated": 1763223600, "ttl": 10}
    ts = datetime(2026, 11, 15, 10, 0, 0, tzinfo=timezone.utc)
    fetch_ts = (
        datetime.now(timezone.utc)
        if live_ingest_ts
        else datetime(2026, 11, 15, 10, 0, 5, tzinfo=timezone.utc)
    )

    info_envelopes = [
        StationInfoEnvelope.build(
            feed_meta,
            StationInfo(
                system_id="velobixi",
                station_id="1",
                name="Drummond / de Maisonneuve",
                short_name="6001",
                lat=45.4996545,
                lon=-73.5763353,
                capacity=23,
                is_charging=False,
                source_version="2.2",
                updated_at=ts,
            ),
        ),
        StationInfoEnvelope.build(
            feed_meta,
            StationInfo(
                system_id="velobixi",
                station_id="2",
                name="Ste-Catherine / Dézéry",
                short_name="6002",
                lat=45.5392296,
                lon=-73.5410885,
                capacity=30,
                is_charging=False,
                source_version="2.2",
                updated_at=ts,
            ),
        ),
    ]
    weather_envelopes = [
        WeatherEnvelope.build(
            WeatherMessage(
                location_id="montreal",
                latitude=45.49215,
                longitude=-73.56103,
                time=ts,
                fetch_time=fetch_ts,
                data_type="observed",
                interval=900,
                temperature_2m=8.3,
                relative_humidity_2m=90,
                precipitation=0.0,
                rain=0.0,
                snowfall=0.0,
                wind_speed_10m=9.7,
                wind_direction_10m=336,
                wind_gusts_10m=22.0,
                visibility=14900.0,
                weather_code=3,
            )
        ),
        WeatherEnvelope.build(
            WeatherMessage(
                location_id="nyc",
                latitude=40.710335,
                longitude=-73.99308,
                time=ts,
                fetch_time=fetch_ts,
                data_type="observed",
                interval=900,
                temperature_2m=13.8,
                relative_humidity_2m=51,
                precipitation=0.0,
                rain=0.0,
                snowfall=0.0,
                wind_speed_10m=26.3,
                wind_direction_10m=289,
                wind_gusts_10m=45.0,
                visibility=35900.0,
                weather_code=1,
            )
        ),
    ]
    return info_envelopes, weather_envelopes


def produce_delta_alert_scenarios(
    producer: Producer,
    topic: str,
    step_delay: float,
    live_ingest_ts: bool = False,
) -> None:
    info_envs, weather_envs = _build_aux_delta_alert_events(live_ingest_ts=live_ingest_ts)
    for env in info_envs:
        producer.produce(env.topic, key=env.key(), value=env.model_dump_json())
        producer.poll(0)
        print(f"Sent [INFO {env.payload.name}] topic={env.topic} key={env.key()}")
    for env in weather_envs:
        producer.produce(env.topic, key=env.key(), value=env.model_dump_json())
        producer.poll(0)
        print(f"Sent [WEATHER {env.payload.location_id}] topic={env.topic} key={env.key()}")

    for label, env in _build_delta_alert_events():
        if step_delay > 0:
            time.sleep(step_delay)
        producer.produce(topic, key=env.key(), value=env.model_dump_json())
        producer.poll(0)
        print(f"Sent [{label}] key={env.key()} last_reported={env.payload.last_reported.isoformat()}")
    producer.flush(10)


def produce_test_scenarios(producer: Producer, topic: str, step_delay: float) -> None:
    events = _build_test_events()
    labels = [
        "VALID_1 (10:00Z)",
        "VALID_2 (10:20Z)",
        "DUPLICATE (10:20Z)",
        "VALID_3 (10:21Z)",
        "LATE (10:05Z)",
    ]

    # Optionally pause between batches when testing against a live continuous stream
    for idx, (env, label) in enumerate(zip(events, labels)):
        if idx in (2, 4) and step_delay > 0:
            print(f"Waiting {step_delay}s so Spark advances micro-batch watermark...")
            time.sleep(step_delay)
        producer.produce(topic, key=env.key(), value=env.model_dump_json())
        producer.poll(0)
        print(f"Sent [{label}] key={env.key()} last_reported={env.payload.last_reported.isoformat()}")
    producer.flush(10)


def produce_mock_files(
    producer: Producer,
    topic_override: Optional[str],
    pattern: str,
    limit: Optional[int],
    live_ingest_ts: bool = False,
) -> None:
    paths = sorted(glob.glob(pattern))
    if not paths:
        raise FileNotFoundError(f"No mock files matched: {pattern}")

    sent = 0
    for path in paths:
        with open(path, encoding="utf-8") as f:
            for line in f:
                raw = line.strip()
                if not raw:
                    continue
                env = parse_envelope(raw)
                payload_out = raw
                if live_ingest_ts:
                    obj = json.loads(raw)
                    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"
                    obj["fetched_at"] = now_iso
                    payload_dict = obj.get("payload")
                    if isinstance(payload_dict, dict):
                        if env.record_type == "station_status":
                            payload_dict["ingest_ts"] = now_iso
                        elif env.record_type == "weather_message":
                            payload_dict["fetch_time"] = now_iso
                    payload_out = json.dumps(obj, ensure_ascii=False)
                target_topic = topic_override or env.topic
                producer.produce(target_topic, key=env.key(), value=payload_out)
                producer.poll(0)
                sent += 1
                if limit and sent >= limit:
                    producer.flush(10)
                    print(f"Sent {sent} mock messages to Kafka (limit reached).")
                    return
    producer.flush(10)
    print(f"Sent {sent} mock messages from {len(paths)} file(s) to Kafka.")


def main() -> None:
    ap = argparse.ArgumentParser(description="Replay mock/test GBFS & Open-Meteo messages into Kafka")
    ap.add_argument(
        "--kafka",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers",
    )
    ap.add_argument(
        "--topic",
        default=None,
        help="Optional Kafka topic override (default: envelope's native topic)",
    )
    ap.add_argument(
        "--mode",
        choices=["test-scenarios", "delta-alert-scenarios", "mock-files"],
        default="test-scenarios",
    )
    ap.add_argument("--files", default="out/*.jsonl", help="Glob pattern for mock JSONL")
    ap.add_argument("--limit", type=int, default=None, help="Max records to send in mock-files mode")
    ap.add_argument(
        "--step-delay",
        type=float,
        default=0.0,
        help="Seconds to pause between valid batch and dup/late events when testing against live streaming",
    )
    ap.add_argument(
        "--live-ingest-ts",
        action="store_true",
        help="Stamp current UTC time onto ingest_ts/fetch_time/fetched_at for live E2E latency tests",
    )
    args = ap.parse_args()

    producer = Producer({"bootstrap.servers": args.kafka, "compression.type": "lz4"})
    if args.mode == "test-scenarios":
        produce_test_scenarios(producer, args.topic or StationStatusEnvelope.topic, args.step_delay)
    elif args.mode == "delta-alert-scenarios":
        produce_delta_alert_scenarios(
            producer,
            args.topic or StationStatusEnvelope.topic,
            args.step_delay,
            live_ingest_ts=args.live_ingest_ts,
        )
    else:
        produce_mock_files(
            producer,
            args.topic,
            args.files,
            args.limit,
            live_ingest_ts=args.live_ingest_ts,
        )


if __name__ == "__main__":
    main()
