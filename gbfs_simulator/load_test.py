"""Kiểm thử tải cho Simulator & Kafka Producer (ING-T7).

Hỗ trợ:
- Đo throughput sinh & đẩy message ở các mức tải (100 -> 50.000 msg/s).
- Tinh chỉnh tham số producer (batch.size, linger.ms, compression.type).
- Hỗ trợ --dry-run (không cần Kafka broker) để đo tốc độ sinh/serialize,
  hoặc --sink kafka để đo throughput thực tế vào Kafka.
"""
from __future__ import annotations

import argparse
import json
import time
from dataclasses import dataclass
from typing import Any


@dataclass
class LoadResult:
    target_rate: int
    duration_s: float
    sent_count: int
    achieved_rate: float
    avg_latency_ms: float
    p95_latency_ms: float
    errors: int


def _make_sample_payload(i: int, ts: int) -> bytes:
    msg = {
        "schema_version": "1.0",
        "source": "simulator",
        "system_id": "load_test_sys",
        "station_id": f"st_{i % 1000:04d}",
        "num_bikes_available": i % 20,
        "num_docks_available": 20 - (i % 20),
        "is_installed": True,
        "is_renting": True,
        "is_returning": True,
        "last_reported": ts,
        "ingest_timestamp": ts,
    }
    return json.dumps(msg, separators=(",", ":")).encode("utf-8")


def run_level(
    target_rate: int,
    duration_s: float,
    sink_mode: str,
    bootstrap_servers: str,
    topic: str,
    batch_size: int,
    linger_ms: int,
    compression: str,
) -> LoadResult:
    producer = None
    errors = 0
    if sink_mode == "kafka":
        from confluent_kafka import Producer

        producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "batch.size": batch_size,
                "linger.ms": linger_ms,
                "compression.type": compression,
                "acks": "1",
                "queue.buffering.max.messages": 200000,
            }
        )

    def _on_delivery(err, _msg):
        nonlocal errors
        if err is not None:
            errors += 1

    latencies_ms: list[float] = []
    sent = 0
    start = time.perf_counter()
    deadline = start + duration_s
    next_tick = start
    interval = 1.0 / target_rate

    while True:
        now = time.perf_counter()
        if now >= deadline:
            break
        if now < next_tick:
            time.sleep(min(0.002, next_tick - now))
            continue

        t0 = time.perf_counter()
        payload = _make_sample_payload(sent, int(time.time()))
        if producer is not None:
            producer.produce(topic, key=f"st_{sent % 1000:04d}".encode("utf-8"), value=payload, on_delivery=_on_delivery)
            if sent % 500 == 0:
                producer.poll(0)
        latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        sent += 1
        next_tick += interval

    if producer is not None:
        producer.flush(10.0)

    elapsed = max(1e-6, time.perf_counter() - start)
    latencies_ms.sort()
    p95 = latencies_ms[int(0.95 * len(latencies_ms))] if latencies_ms else 0.0
    avg = sum(latencies_ms) / len(latencies_ms) if latencies_ms else 0.0
    return LoadResult(
        target_rate=target_rate,
        duration_s=round(elapsed, 2),
        sent_count=sent,
        achieved_rate=round(sent / elapsed, 1),
        avg_latency_ms=round(avg, 4),
        p95_latency_ms=round(p95, 4),
        errors=errors,
    )


def format_markdown_table(results: list[LoadResult]) -> str:
    lines = [
        "| Mức tải mục tiêu (msg/s) | Thời gian (s) | Tổng message | Throughput đạt được (msg/s) | Avg serialize/produce (ms) | P95 (ms) | Lỗi |",
        "|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        lines.append(
            f"| {r.target_rate:,} | {r.duration_s} | {r.sent_count:,} | {r.achieved_rate:,} | {r.avg_latency_ms} | {r.p95_latency_ms} | {r.errors} |"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Kiểm thử tải Simulator / Kafka Producer")
    parser.add_argument("--rates", default="100,1000,5000,10000,25000,50000")
    parser.add_argument("--duration", type=float, default=2.0)
    parser.add_argument("--sink", choices=["dry-run", "kafka"], default="dry-run")
    parser.add_argument("--kafka", default="localhost:9092")
    parser.add_argument("--topic", default="station.status")
    parser.add_argument("--batch-size", type=int, default=65536)
    parser.add_argument("--linger-ms", type=int, default=10)
    parser.add_argument("--compression", default="lz4")
    args = parser.parse_args()

    rates = [int(x.strip()) for x in args.rates.split(",") if x.strip()]
    results = [
        run_level(
            target_rate=r,
            duration_s=args.duration,
            sink_mode=args.sink,
            bootstrap_servers=args.kafka,
            topic=args.topic,
            batch_size=args.batch_size,
            linger_ms=args.linger_ms,
            compression=args.compression,
        )
        for r in rates
    ]
    print(format_markdown_table(results))


if __name__ == "__main__":
    main()
