import numpy as np

from btl_bigdata.gbfs_simulator.simulator.config import load_config
from btl_bigdata.gbfs_simulator.simulator.engine import Engine
from btl_bigdata.gbfs_simulator.simulator.publisher import Publisher


class Cap:
    def __init__(self): self.msgs = []
    def send(self, topic, key, value): self.msgs.append((topic, key, value))
    def poll(self): pass
    def flush(self): pass


CFG = load_config("simulator_config.yaml")
GOOD = {"station_id": "s1", "num_bikes_available": 3, "is_installed": True, "is_renting": True,
        "is_returning": True, "last_reported": 1700000000}


def test_valid_goes_to_main_topic():
    cap = Cap()
    assert Publisher(cap, CFG, inject_rate=0).send("station_status", "s1", GOOD, 1700000001)
    topic, key, v = cap.msgs[0]
    assert topic == "station.status" and key == "s1"
    assert v["schema_version"] == "1.0" and v["source"] == "sim" and v["ingested_at"] == 1700000001


def test_invalid_goes_to_dlq():
    cap = Cap()
    pub = Publisher(cap, CFG, inject_rate=0)
    assert not pub.send("station_status", "s1", {**GOOD, "num_bikes_available": -1}, 1700000001)
    topic, _, env = cap.msgs[0]
    assert topic == "dlq" and env["original_topic"] == "station.status"
    assert env["error_type"] == "schema_validation" and "num_bikes_available" in env["error_message"]
    assert pub.registry.validate("dlq", env) is None          # envelope DLQ cũng hợp lệ theo schema


def test_injection_all_invalid():
    cap = Cap()
    pub = Publisher(cap, CFG, rng=np.random.default_rng(1), inject_rate=1.0)
    for i in range(50):
        pub.send("station_status", "s1", GOOD, 1700000001)
    assert all(t == "dlq" for t, _, _ in cap.msgs) and pub.stats["dlq"] == 50


def test_engine_messages_all_match_schema():
    """Mọi message simulator sinh ra (cả 3 kịch bản, thời tiết, xe) phải hợp lệ -> không có gì vào DLQ."""
    cfg = load_config("simulator_config.yaml")
    cfg["dlq"]["inject_invalid_rate"] = 0
    cap = Cap()
    e = Engine(cfg, cap, seed=7)
    e.publish_information()
    for name in ("storm", "truck", "outage"):
        e.scn.trigger(name)
    for _ in range(400):
        e.tick(15.0)
    topics = {t for t, _, _ in cap.msgs}
    assert topics == {"station.info", "station.status", "vehicle.status", "weather"}, topics
    assert e.pub.stats["dlq"] == 0
