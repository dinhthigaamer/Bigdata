import json
from pathlib import Path

from common.envelope import (
    DlqEnvelope,
    RawEnvelope,
    StationInfoEnvelope,
    StationStatusEnvelope,
    WeatherEnvelope,
    parse_envelope,
)
from gbfs_simulator.simulator.config import load_config
from gbfs_simulator.simulator.engine import Engine
from gbfs_simulator.simulator.sinks import DryRunSink

CONFIG_PATH = Path(__file__).resolve().parents[1] / "simulator_config.yaml"


class _CapturingDryRunSink(DryRunSink):
    def __init__(self, cfg=None):
        super().__init__(print_every=0, cfg=cfg)
        self.sent = []

    def send(self, topic, key, value):
        data = self._wrap_safe(topic, value)
        if data is None:
            return
        self.count += 1
        self.sent.append((topic, key, data))


def test_engine_wraps_messages_with_common_envelopes():
    cfg = load_config(str(CONFIG_PATH))
    cfg["simulation"]["num_stations"] = 20
    cfg["vehicles"]["num_vehicles"] = 10
    cfg["dlq"]["inject_invalid_rate"] = 0.05

    sink = _CapturingDryRunSink(cfg=cfg)
    engine = Engine(cfg, sink, seed=42)
    engine.publish_information()
    for _ in range(100):
        engine.tick(15.0)

    assert sink.wrap_failed == 0
    assert sink.count > 0

    expected_types = {
        "station.info": StationInfoEnvelope,
        "station.status": StationStatusEnvelope,
        "weather": WeatherEnvelope,
        "ingestion.dlq": DlqEnvelope,
    }
    seen_topics = set()

    for topic, _key, raw_json in sink.sent:
        seen_topics.add(topic)
        if topic in expected_types:
            env = parse_envelope(raw_json)
            assert isinstance(env, expected_types[topic])
            assert not isinstance(env, RawEnvelope)
        elif topic == "vehicle.status":
            obj = json.loads(raw_json)
            assert "vehicle_id" in obj
            assert obj.get("record_type") != "raw_response"
        else:
            raise AssertionError(f"Unexpected topic: {topic}")

    assert {"station.info", "station.status", "weather"}.issubset(seen_topics)
