"""Đích ghi message: Kafka (confluent-kafka) hoặc dry-run. Mọi message được bọc envelope trước khi ghi."""
import hashlib
import json
import logging
from datetime import datetime, timezone

log = logging.getLogger("sink")

# Đường dẫn import envelope.py; sửa lại cho khớp cấu trúc repo nếu khác.
_ENVELOPE_CANDIDATES = ("common.schemas.envelope", "common.envelope", "envelope")
_env_mod = None


def _envelope_module():
    """Import lười để import sinks.py không bao giờ lỗi (kể cả khi thiếu pydantic/common)."""
    global _env_mod
    if _env_mod is None:
        import importlib
        errors = []
        for name in _ENVELOPE_CANDIDATES:
            try:
                _env_mod = importlib.import_module(name)
                break
            except ImportError as e:
                errors.append(f"{name}: {e}")
        if _env_mod is None:
            raise ImportError("Không import được envelope.py, đã thử: " + "; ".join(errors))
    return _env_mod


class _EnvelopeSink:
    """Logic bọc envelope dùng chung cho các sink."""

    def _init_envelope(self):
        _envelope_module()  # lỗi đường dẫn sẽ báo ngay khi tạo sink, không đợi tới lúc gửi
        self.wrap_failed = 0

    def _wrap(self, topic, value):
        """dict từ Publisher -> chuỗi JSON của envelope."""
        env = _envelope_module()
        system_id = value.get("system_id", "unknown")

        # Bản ghi lỗi từ Publisher.to_dlq -> DlqEnvelope
        if "error_type" in value and "original_topic" in value:
            try:
                original = json.loads(value.get("payload", "null"))
            except (TypeError, ValueError):
                original = value.get("payload")
            failed_at = value.get("failed_at")
            e = env.DlqEnvelope(
                system_id=system_id,
                original_topic=value["original_topic"],
                original_record_type=value["original_topic"],
                original_data=original,
                error_type=value["error_type"],
                error_message=value.get("error_message", ""),
                **({"failed_at": datetime.fromtimestamp(failed_at, tz=timezone.utc)}
                   if isinstance(failed_at, (int, float)) else {}),
            )
            return e.model_dump_json()

        # Dữ liệu mô phỏng -> RawEnvelope (giữ nguyên trạng, không validate payload)
        body = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
        e = env.RawEnvelope.build(
            system_id=system_id,
            source_kind=value.get("source", "sim"),
            feed_name=topic,
            body=value,
            url=f"sim://{topic}",
            http_status=200,
            body_sha256=hashlib.sha256(body).hexdigest(),
            body_bytes=len(body),
        )
        return e.model_dump_json()

    def _wrap_safe(self, topic, value):
        try:
            return self._wrap(topic, value)
        except Exception as ex:  # không để 1 bản ghi hỏng làm sập cả mô phỏng
            self.wrap_failed += 1
            log.error("Bọc envelope lỗi (topic=%s): %s", topic, ex)
            return None


class DryRunSink(_EnvelopeSink):
    def __init__(self, print_every=0):
        self.count = 0
        self.print_every = print_every
        self._init_envelope()

    def send(self, topic, key, value):
        data = self._wrap_safe(topic, value)
        if data is None:
            return
        self.count += 1
        if self.print_every and self.count % self.print_every == 0:
            print(topic, key, data)

    def poll(self):
        pass

    def flush(self):
        pass


class KafkaSink(_EnvelopeSink):
    def __init__(self, cfg):
        from confluent_kafka import Producer
        k = cfg["kafka"]
        self.cfg = cfg
        self.delivered = 0
        self.failed = 0
        self._init_envelope()
        self.producer = Producer({
            "bootstrap.servers": k["bootstrap_servers"],
            "linger.ms": k["producer"]["linger_ms"],
            "compression.type": k["producer"]["compression"],
            "enable.idempotence": True,
        })
        self.ensure_topics()

    def ensure_topics(self):
        from confluent_kafka.admin import AdminClient, NewTopic
        k = self.cfg["kafka"]
        admin = AdminClient({"bootstrap.servers": k["bootstrap_servers"]})
        topics = [NewTopic(t["name"], num_partitions=t["partitions"], replication_factor=1,
                           config=t.get("config", {})) for t in k["topics"].values()]
        for name, fut in admin.create_topics(topics).items():
            try:
                fut.result(timeout=20)
                log.info("Đã tạo topic %s", name)
            except Exception as e:  # topic đã tồn tại là bình thường
                log.info("Topic %s: %s", name, e)

    def _on_delivery(self, err, msg):
        if err is not None:
            self.failed += 1
            log.error("Gửi lỗi: %s", err)
        else:
            self.delivered += 1

    def send(self, topic, key, value):
        payload = self._wrap_safe(topic, value)
        if payload is None:
            return
        data = payload.encode()
        while True:
            try:
                self.producer.produce(topic, key=key.encode(), value=data, on_delivery=self._on_delivery)
                break
            except BufferError:
                self.producer.poll(0.1)
        self.producer.poll(0)

    def poll(self):
        self.producer.poll(0)

    def flush(self):
        self.producer.flush(10)