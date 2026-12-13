"""Đích ghi message: Kafka (confluent-kafka) hoặc dry-run. Mọi message được bọc envelope trước khi ghi."""
import json
import logging
from datetime import datetime, timezone

log = logging.getLogger("sink")

# Đường dẫn import envelope.py; sửa lại cho khớp cấu trúc repo nếu khác.
_ENVELOPE_CANDIDATES = ("common.envelope", "common.schemas.envelope", "envelope")
_env_mod = None

_DEFAULT_TOPIC_LOGICAL = {
    "gbfs.station_information": "station_info",
    "station.info": "station_info",
    "gbfs.station_status": "station_status",
    "station.status": "station_status",
    "weather.open_meteo": "weather",
    "weather": "weather",
    "vehicle.status": "vehicle_status",
    "ingestion.dlq": "dlq",
    "dlq": "dlq",
}

_STATION_INFO_KNOWN = {
    "schema_version", "system_id", "source", "ingested_at",
    "station_id", "name", "short_name", "lat", "lon",
    "capacity", "region_id", "is_charging",
}

_STATION_STATUS_KNOWN = {
    "schema_version", "system_id", "source", "ingested_at",
    "station_id", "num_bikes_available", "num_bikes_disabled",
    "num_docks_available", "num_docks_disabled", "num_ebikes_available",
    "is_installed", "is_renting", "is_returning", "last_reported",
    "vehicle_types_available",
}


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

    def _init_envelope(self, cfg=None):
        _envelope_module()  # lỗi đường dẫn sẽ báo ngay khi tạo sink, không đợi tới lúc gửi
        self.wrap_failed = 0
        self._gbfs_version = str((cfg or {}).get("gbfs", {}).get("version", "2.3"))
        self._station_ttl = (cfg or {}).get("simulation", {}).get("ttl_seconds")
        topics = (cfg or {}).get("kafka", {}).get("topics", {})
        self._topic_to_logical = {
            v["name"]: k for k, v in topics.items() if isinstance(v, dict) and "name" in v
        }

    def _resolve_logical(self, topic):
        return self._topic_to_logical.get(topic) or _DEFAULT_TOPIC_LOGICAL.get(topic)

    def _wrap(self, topic, value):
        """dict từ Publisher -> chuỗi JSON của envelope tương ứng trong common.envelope."""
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

        logical = self._resolve_logical(topic)
        ts = value.get("ingested_at")
        ts_dt = datetime.fromtimestamp(ts, tz=timezone.utc) if isinstance(ts, (int, float)) else datetime.now(timezone.utc)

        if logical == "station_info":
            payload = env.StationInfo(
                system_id=system_id,
                station_id=str(value["station_id"]),
                name=value["name"],
                short_name=value.get("short_name"),
                lat=value["lat"],
                lon=value["lon"],
                capacity=value.get("capacity"),
                region_id=value.get("region_id"),
                is_charging=bool(value.get("is_charging", False)),
                extra={k: v for k, v in value.items() if k not in _STATION_INFO_KNOWN},
                source_version=self._gbfs_version,
                updated_at=ts_dt,
            )
            e = env.StationInfoEnvelope.build(
                feed={"version": self._gbfs_version},
                payload=payload,
                source_last_updated=ts,
                fetched_at=ts_dt,
                system_id=system_id,
            )
            return e.model_dump_json()

        if logical == "station_status":
            last_reported_raw = value.get("last_reported")
            last_reported_dt = env.to_dt(last_reported_raw)
            payload = env.StationStatus(
                system_id=system_id,
                station_id=str(value["station_id"]),
                snapshot_ts=last_reported_dt or ts_dt,
                last_reported=last_reported_dt,
                num_bikes_available=value["num_bikes_available"],
                num_bikes_disabled=value.get("num_bikes_disabled", 0),
                num_docks_available=value.get("num_docks_available", 0),
                num_docks_disabled=value.get("num_docks_disabled", 0),
                num_ebikes_available=value.get("num_ebikes_available"),
                is_installed=bool(value["is_installed"]),
                is_renting=bool(value["is_renting"]),
                is_returning=bool(value["is_returning"]),
                vehicle_types_available=value.get("vehicle_types_available") or [],
                extra={k: v for k, v in value.items() if k not in _STATION_STATUS_KNOWN},
                source_version=self._gbfs_version,
                ingest_ts=ts_dt,
            )
            e = env.StationStatusEnvelope.build(
                feed={"version": self._gbfs_version, "ttl": self._station_ttl},
                payload=payload,
                source_last_updated=last_reported_raw or ts,
                fetched_at=ts_dt,
                system_id=system_id,
            )
            return e.model_dump_json()

        if logical == "weather":
            t_raw = value["time"]
            if isinstance(t_raw, (int, float)):
                obs_dt = datetime.fromtimestamp(t_raw, tz=timezone.utc)
            else:
                obs_dt = datetime.fromisoformat(str(t_raw).replace("Z", "+00:00"))
                if obs_dt.tzinfo is None:
                    obs_dt = obs_dt.replace(tzinfo=timezone.utc)
            payload = env.WeatherMessage(
                location_id=value.get("location_id") or system_id,
                latitude=value["latitude"],
                longitude=value["longitude"],
                time=obs_dt,
                fetch_time=ts_dt,
                data_type=value.get("data_type", "observed"),
                interval=value["interval"],
                temperature_2m=value.get("temperature_2m"),
                relative_humidity_2m=value.get("relative_humidity_2m"),
                precipitation=value.get("precipitation"),
                rain=value.get("rain"),
                snowfall=value.get("snowfall"),
                wind_speed_10m=value.get("wind_speed_10m"),
                wind_direction_10m=value.get("wind_direction_10m"),
                wind_gusts_10m=value.get("wind_gusts_10m"),
                visibility=value.get("visibility"),
                weather_code=value.get("weather_code"),
            )
            e = env.WeatherEnvelope.build(payload)
            return e.model_dump_json()

        # Các topic chưa có envelope riêng trong common/envelope.py (vd: vehicle.status)
        return json.dumps(value, ensure_ascii=False)

    def _wrap_safe(self, topic, value):
        try:
            return self._wrap(topic, value)
        except Exception as ex:  # không để 1 bản ghi hỏng làm sập cả mô phỏng
            self.wrap_failed += 1
            log.error("Bọc envelope lỗi (topic=%s): %s", topic, ex)
            return None


class DryRunSink(_EnvelopeSink):
    def __init__(self, print_every=0, cfg=None):
        self.count = 0
        self.print_every = print_every
        self._init_envelope(cfg)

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
        self._init_envelope(cfg)
        self.producer = Producer({
            "bootstrap.servers": k["bootstrap_servers"],
            "linger.ms": k["producer"]["linger_ms"],
            "compression.type": k["producer"]["compression"],
            "enable.idempotence": True,
        })
        if k.get("ensure_topics", False):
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