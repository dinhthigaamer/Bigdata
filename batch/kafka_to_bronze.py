"""BAT-T2 (Job C): Đọc envelope từ Kafka hoặc JSONL, ghi nguyên bản vào Bronze Parquet."""
import argparse
import glob
import json
import logging
import os
import signal
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from batch.config import (
    ALL_TOPICS,
    LEGACY_TOPIC_TO_DATASET,
    TOPIC_TO_DATASET,
    BatchConfig,
    load_config,
)
from batch.storage import ensure_local_layout, resolve_pyarrow_fs_and_path

log = logging.getLogger("gbfs.batch.bronze")

RECORD_TYPE_TO_TOPIC = {
    "station_status": "station.status",
    "station.status": "station.status",
    "station_information": "station.info",
    "weather_message": "weather",
}

KNOWN_TOPIC_PREFIXES = tuple(ALL_TOPICS) + tuple(LEGACY_TOPIC_TO_DATASET.keys())
SKIPPED_FILE_PREFIXES = ("ingestion.dlq", "dlq.", "raw.http_response", "vehicle.status.")

BRONZE_SCHEMA = pa.schema([
    pa.field("topic", pa.string()),
    pa.field("message_key", pa.string()),
    pa.field("raw_envelope", pa.string()),
    pa.field("schema_version", pa.string()),
    pa.field("record_type", pa.string()),
    pa.field("system_id", pa.string()),
    pa.field("fetched_at", pa.string()),
    pa.field("bronze_ingest_ts", pa.timestamp("us", tz="UTC")),
])


def _extract_record(raw: str, default_topic: str = "station.status", key: Optional[str] = None) -> tuple[Optional[str], dict]:
    """Trích metadata envelope để chia phân vùng ngày/giờ, giữ nguyên `raw_envelope`."""
    now = datetime.now(timezone.utc)
    obj = {}
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            obj = parsed
    except json.JSONDecodeError:
        pass

    record_type = obj.get("record_type")
    if record_type in ("dlq", "raw_response", "free_bike_status"):
        return None, {}
    if record_type == "station.status":
        record_type = "station_status"
    topic = RECORD_TYPE_TO_TOPIC.get(record_type, default_topic)
    dataset = TOPIC_TO_DATASET.get(topic) or LEGACY_TOPIC_TO_DATASET.get(topic, "station_status")
    fetched_at = obj.get("fetched_at")

    part_dt = now
    if fetched_at:
        try:
            dt = datetime.fromisoformat(str(fetched_at).replace("Z", "+00:00"))
            part_dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        except ValueError:
            pass

    return dataset, {
        "topic": topic,
        "message_key": key,
        "raw_envelope": raw,
        "schema_version": str(obj["schema_version"]) if obj.get("schema_version") is not None else None,
        "record_type": record_type,
        "system_id": obj.get("system_id"),
        "fetched_at": str(fetched_at) if fetched_at is not None else None,
        "bronze_ingest_ts": now,
        "part": (part_dt.year, part_dt.month, part_dt.day, part_dt.hour),
    }


def flush_to_bronze(cfg: BatchConfig, dataset: str, rows: List[dict]) -> int:
    """Ghi lô bản ghi vào `<bronze>/<dataset>/year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet`."""
    if not rows:
        return 0
    fs, root = resolve_pyarrow_fs_and_path(cfg, "bronze", dataset)
    by_part: Dict[tuple, List[dict]] = defaultdict(list)
    for r in rows:
        by_part[r["part"]].append({k: v for k, v in r.items() if k != "part"})

    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    for (y, m, d, h), items in by_part.items():
        part_dir = f"{root}/year={y:04d}/month={m:02d}/day={d:02d}/hour={h:02d}"
        if isinstance(fs, pafs.LocalFileSystem):
            Path(part_dir).mkdir(parents=True, exist_ok=True)
        path = f"{part_dir}/part-{ts_tag}-{uuid.uuid4().hex[:6]}.parquet"
        pq.write_table(pa.Table.from_pylist(items, schema=BRONZE_SCHEMA), path, filesystem=fs, compression="snappy")
        log.info("[Bronze:%s] +%d bản ghi -> %s", dataset, len(items), path)
    return len(rows)


def read_files(cfg: BatchConfig, patterns: List[str], batch_size: Optional[int] = None) -> Dict[str, int]:
    """Đọc các file JSONL (bỏ qua file DLQ/raw/vehicle.status) và xả lô xuống Bronze."""
    limit = batch_size or cfg.kafka.batch_size
    buckets: Dict[str, List[dict]] = defaultdict(list)
    stats: Dict[str, int] = defaultdict(int)
    files = sorted({Path(p) for pat in patterns for p in (glob.glob(pat) or [pat]) if Path(p).is_file()})
    for path in files:
        if path.name.startswith(SKIPPED_FILE_PREFIXES):
            log.info("[Bronze] Bỏ qua file DLQ/raw: %s", path)
            continue
        default_topic = next((t for t in KNOWN_TOPIC_PREFIXES if path.name.startswith(t)), "station.status")
        with open(path, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    ds, row = _extract_record(line.strip(), default_topic=default_topic)
                    if ds is not None:
                        buckets[ds].append(row)
                        if len(buckets[ds]) >= limit:
                            stats[ds] += flush_to_bronze(cfg, ds, buckets[ds])
                            buckets[ds].clear()
    for ds, rows in list(buckets.items()):
        if rows:
            stats[ds] += flush_to_bronze(cfg, ds, rows)
            buckets[ds].clear()
    return dict(stats)


def read_kafka(
    cfg: BatchConfig,
    bootstrap: str,
    topics: List[str],
    flush_sec: int,
    batch_size: Optional[int] = None,
) -> Dict[str, int]:
    """Nghe Kafka, gom lô ghi Bronze Parquet định kỳ kèm commit offset."""
    from confluent_kafka import Consumer, KafkaError

    limit = batch_size or cfg.kafka.batch_size
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": cfg.kafka.consumer_group,
        "auto.offset.reset": cfg.kafka.starting_offsets,
        "enable.auto.commit": False,
    })
    c.subscribe(topics)
    log.info(
        "[Bronze] Đang nghe Kafka %s | topics=%s | backend=%s | batch_size=%d",
        bootstrap, topics, cfg.storage.backend, limit,
    )

    stop = False

    def _stop(*_) -> None:
        nonlocal stop
        stop = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _stop)

    buffers: Dict[str, List[dict]] = defaultdict(list)
    stats: Dict[str, int] = defaultdict(int)
    last_flush = time.monotonic()

    try:
        while not stop:
            msg = c.poll(1.0)
            if msg is not None:
                err = msg.error()
                if err is not None:
                    if err.code() != KafkaError._PARTITION_EOF:
                        log.warning("[Bronze] Lỗi Kafka: %s", err)
                else:
                    val = msg.value().decode("utf-8", errors="replace")
                    key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
                    ds, row = _extract_record(val, default_topic=msg.topic(), key=key)
                    if ds is not None:
                        buffers[ds].append(row)

            total_buf = sum(len(v) for v in buffers.values())
            if total_buf >= limit or (total_buf > 0 and time.monotonic() - last_flush >= flush_sec):
                for ds, rows in list(buffers.items()):
                    stats[ds] += flush_to_bronze(cfg, ds, rows)
                    buffers[ds].clear()
                c.commit(asynchronous=False)
                last_flush = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        for ds, rows in list(buffers.items()):
            stats[ds] += flush_to_bronze(cfg, ds, rows)
        try:
            c.commit(asynchronous=False)
        except Exception:
            pass
        c.close()
    return dict(stats)


def main() -> None:
    ap = argparse.ArgumentParser(description="BAT-T2 (Job C): Ghi dữ liệu từ Kafka hoặc JSONL vào Bronze Parquet")
    ap.add_argument("--file", nargs="+")
    ap.add_argument("--kafka", default=None)
    ap.add_argument("--topic", action="append")
    ap.add_argument("--flush-interval", type=int, default=60)
    ap.add_argument("--batch-size", type=int, default=None)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    ensure_local_layout(cfg)

    if args.file:
        stats = read_files(cfg, args.file, batch_size=args.batch_size)
    else:
        stats = read_kafka(
            cfg,
            args.kafka or cfg.kafka.bootstrap_servers,
            args.topic or list(ALL_TOPICS),
            args.flush_interval,
            batch_size=args.batch_size,
        )
    print("\nTổng kết nạp Bronze:", stats)


if __name__ == "__main__":
    main()
