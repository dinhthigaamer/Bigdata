"""Thu chỉ số giám sát pipeline và ghi vào bigdata.pipeline_metrics (SRV-T5).

Mỗi chu kỳ (mặc định 15 giây) ghi:
- source='kafka',  metric='end_offset',  label=<topic>    : tổng offset cuối của topic (đếm số message đã vào).
  Tốc độ message/giây và tỷ lệ đúng schema (1 - message DLQ / tổng message) tính trong Grafana từ chỉ số này.
- source='kafka',  metric='lag',         label=<query>/<topic> : số message Spark chưa xử lý,
  = offset cuối - offset trong checkpoint mới nhất của Spark (Spark không commit offset về Kafka).
- source='speed',  metric=<tên>,         label=<system_id hoặc ''> : chỉ số từng chu kỳ của Job A,
  đọc thêm dòng mới từ speed/logs/metrics_log.jsonl (reporting_ratio, e2e_latency_p95_ms, ...).

Biến môi trường: CH_* (như ch_writer), KAFKA_BOOTSTRAP_SERVERS, SPARK_CHECKPOINT_DIR,
SPEED_METRICS_LOG, METRICS_INTERVAL_S. Thiếu nguồn nào thì bỏ qua nguồn đó, không dừng.

    python -m serving.monitoring.metrics_exporter            # chạy liên tục
    python -m serving.monitoring.metrics_exporter --once     # một chu kỳ rồi thoát
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger("metrics_exporter")

TOPICS_DEFAULT = "station.status,station.info,vehicle.status,weather,ingestion.dlq,dlq"
SPEED_FIELDS = {
    "input_rows": ("quality", "input_rows"),
    "valid_rows": ("quality", "valid_rows"),
    "missing_data_dropped": ("quality", "missing_data_dropped"),
    "dup_or_stale_skipped": ("quality", "dup_or_stale_skipped"),
    "reporting_stations": ("coverage", "reporting_stations"),
    "known_stations": ("coverage", "known_stations"),
    "reporting_ratio": ("coverage", "reporting_ratio"),
    "silent_stations": ("coverage", "silent_stations"),
    "deltas_emitted": ("processing", "deltas_emitted"),
    "rebalance_filtered": ("processing", "rebalance_filtered"),
    "alerts_emitted": ("processing", "alerts_emitted"),
    "e2e_latency_p50_ms": ("latency_ms", "p50"),
    "e2e_latency_p95_ms": ("latency_ms", "p95"),
    "e2e_latency_max_ms": ("latency_ms", "max"),
}


def _row(ts: datetime, source: str, metric: str, label: str, value) -> dict:
    return {"ts": ts, "source": source, "metric": metric, "label": label, "value": float(value)}


# ---------------------------------------------------------------- Kafka
def kafka_end_offsets(bootstrap: str, topics: list[str]) -> dict[str, dict[int, int]]:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "serving-metrics-exporter",
                  "enable.auto.commit": False})
    try:
        md = c.list_topics(timeout=10)
        out: dict[str, dict[int, int]] = {}
        for t in topics:
            tmd = md.topics.get(t)
            if tmd is None or tmd.error is not None:
                continue
            out[t] = {p: c.get_watermark_offsets(TopicPartition(t, p), timeout=5)[1]
                      for p in tmd.partitions}
        return out
    finally:
        c.close()


def spark_checkpoint_offsets(root: Path) -> dict[str, dict[str, dict[int, int]]]:
    """{tên query: {topic: {partition: offset}}} từ file offsets/<batch> mới nhất của mỗi checkpoint."""
    result: dict[str, dict[str, dict[int, int]]] = {}
    if not root.is_dir():
        return result
    for off_dir in root.rglob("offsets"):
        if not off_dir.is_dir():
            continue
        batches = [p for p in off_dir.iterdir() if p.name.isdigit()]
        if not batches:
            continue
        latest = max(batches, key=lambda p: int(p.name))
        query = str(off_dir.parent.relative_to(root)) if off_dir.parent != root else root.name
        topics: dict[str, dict[int, int]] = {}
        # Dòng 1: "v1", dòng 2: metadata, các dòng sau: offset của từng nguồn dạng {"topic": {"0": 12}}
        for line in latest.read_text(encoding="utf-8").splitlines()[2:]:
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict):
                for topic, parts in obj.items():
                    if isinstance(parts, dict):
                        topics[topic] = {int(p): int(o) for p, o in parts.items()}
        if topics:
            result[query] = topics
    return result


def collect_kafka(ts: datetime, bootstrap: str, topics: list[str], ckpt_root: Path | None) -> list[dict]:
    rows: list[dict] = []
    try:
        ends = kafka_end_offsets(bootstrap, topics)
    except Exception as e:  # noqa: BLE001
        log.warning("Không đọc được Kafka (%s): %s", bootstrap, e)
        return rows
    for topic, parts in ends.items():
        rows.append(_row(ts, "kafka", "end_offset", topic, sum(parts.values())))
    if ckpt_root is None:
        return rows
    for query, topic_offsets in spark_checkpoint_offsets(ckpt_root).items():
        for topic, parts in topic_offsets.items():
            end = ends.get(topic)
            if end is None:
                continue
            lag = sum(max(0, end.get(p, 0) - o) for p, o in parts.items())
            rows.append(_row(ts, "kafka", "lag", f"{query}/{topic}", lag))
    return rows


# ---------------------------------------------------------------- Speed metrics log
class SpeedLogTail:
    """Đọc thêm các dòng mới của metrics_log.jsonl giữa các chu kỳ (xử lý cả khi file bị xoay vòng)."""

    def __init__(self, path: Path, from_start: bool = False):
        self.path = path
        self.pos = 0 if from_start or not path.exists() else path.stat().st_size

    def read_new(self) -> list[dict]:
        if not self.path.exists():
            return []
        size = self.path.stat().st_size
        if size < self.pos:
            self.pos = 0
        with open(self.path, "r", encoding="utf-8") as f:
            f.seek(self.pos)
            lines = f.readlines()
            self.pos = f.tell()
        out = []
        for line in lines:
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return out


def speed_rows(records: list[dict], fallback_ts: datetime) -> list[dict]:
    rows: list[dict] = []
    for rec in records:
        try:
            ts = datetime.fromisoformat(str(rec.get("emitted_at")).replace("Z", "+00:00"))
        except ValueError:
            ts = fallback_ts
        for metric, (group, key) in SPEED_FIELDS.items():
            v = (rec.get(group) or {}).get(key)
            if v is not None:
                rows.append(_row(ts, "speed", metric, "", v))
        for sys_id, vals in ((rec.get("coverage") or {}).get("by_system") or {}).items():
            for key, v in (vals or {}).items():
                if isinstance(v, (int, float)):
                    rows.append(_row(ts, "speed", key, sys_id, v))
    return rows


# ---------------------------------------------------------------- main loop
def main() -> int:
    # Database driver is only needed when running the exporter, not for pure helpers/tests.
    from serving.libs.ch_writer import ClickHouseWriter

    ap = argparse.ArgumentParser(description="Ghi chỉ số giám sát pipeline vào ClickHouse")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--interval", type=float, default=float(os.getenv("METRICS_INTERVAL_S", "15")))
    ap.add_argument("--from-start", action="store_true", help="Đọc lại metrics_log.jsonl từ đầu")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topics = [t.strip() for t in os.getenv("METRICS_TOPICS", TOPICS_DEFAULT).split(",") if t.strip()]
    ckpt = os.getenv("SPARK_CHECKPOINT_DIR", "")
    ckpt_root = Path(ckpt) if ckpt else None
    tail = SpeedLogTail(Path(os.getenv("SPEED_METRICS_LOG", "speed/logs/metrics_log.jsonl")),
                        from_start=args.from_start)

    with ClickHouseWriter() as w:
        while True:
            ts = datetime.now(timezone.utc)
            rows = collect_kafka(ts, bootstrap, topics, ckpt_root) + speed_rows(tail.read_new(), ts)
            if rows:
                try:
                    w.insert_rows("pipeline_metrics", rows)
                except Exception as e:  # noqa: BLE001
                    log.error("Ghi pipeline_metrics lỗi: %s", e)
            log.info("Ghi %d chỉ số", len(rows))
            if args.once:
                return 0
            time.sleep(max(1.0, args.interval - (datetime.now(timezone.utc) - ts).total_seconds()))


if __name__ == "__main__":
    raise SystemExit(main())
