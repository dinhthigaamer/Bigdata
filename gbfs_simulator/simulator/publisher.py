"""Lớp gửi message: thêm metadata, validate theo schema, lỗi -> topic dlq."""
import json
from collections import Counter

from .schema import SCHEMA_VERSION, SchemaRegistry

META = {"schema_version", "system_id", "source", "ingested_at"}
INJECTABLE = {"station_status": "station_id", "vehicle_status": "vehicle_id", "weather": "time"}


def corrupt(logical, msg, rng):
    """Làm hỏng message để kiểm thử DLQ: sai kiểu, ngoài miền giá trị, hoặc thiếu field bắt buộc."""
    msg = dict(msg)
    nums = [k for k, v in msg.items()
            if isinstance(v, (int, float)) and not isinstance(v, bool) and k not in META]
    mode = rng.choice(["type", "range", "missing"])
    if mode == "missing" or not nums:
        msg.pop(INJECTABLE[logical], None)
    elif mode == "type":
        msg[nums[int(rng.integers(len(nums)))]] = "N/A"
    else:
        msg[nums[int(rng.integers(len(nums)))]] = -999
    return msg


class Publisher:
    def __init__(self, sink, cfg, rng=None, source="sim", system_id=None, inject_rate=None):
        self.sink = sink
        self.names = {k: v["name"] for k, v in cfg["kafka"]["topics"].items()}
        self.registry = SchemaRegistry()
        self.source = source
        self.system_id = system_id or cfg["gbfs"]["system_id"]
        self.rng = rng
        self.rate = cfg.get("dlq", {}).get("inject_invalid_rate", 0.0) if inject_rate is None else inject_rate
        self.stats = Counter()

    def send(self, logical, key, value, ts):
        """Gửi 1 message. Trả về True nếu vào topic chính, False nếu bị chuyển sang dlq."""
        msg = {"schema_version": SCHEMA_VERSION, "system_id": self.system_id,
               "source": self.source, "ingested_at": int(ts), **value}
        if self.rate and self.rng is not None and logical in INJECTABLE and self.rng.random() < self.rate:
            msg = corrupt(logical, msg, self.rng)
        error = self.registry.validate(logical, msg)
        if error:
            self.to_dlq(logical, key, msg, error, ts)
            return False
        self.sink.send(self.names[logical], key, msg)
        self.stats[logical] += 1
        return True

    def to_dlq(self, logical, key, payload, error, ts, error_type="schema_validation"):
        env = {
            "schema_version": SCHEMA_VERSION, "system_id": self.system_id, "source": self.source,
            "original_topic": self.names.get(logical, logical), "error_type": error_type,
            "error_message": str(error)[:500], "key": key,
            "payload": json.dumps(payload, default=str, ensure_ascii=False), "failed_at": int(ts),
        }
        self.sink.send(self.names["dlq"], key or "", env)
        self.stats["dlq"] += 1
        self.stats[f"dlq:{error_type}"] += 1

    def poll(self):
        self.sink.poll()

    def flush(self):
        self.sink.flush()
