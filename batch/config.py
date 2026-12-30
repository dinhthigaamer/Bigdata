"""Cấu hình trung tâm cho Batch Layer (S3, Kafka, ClickHouse, phiên bản ghim và ngưỡng nghiệp vụ)."""
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict

try:
    from dotenv import load_dotenv
except ImportError:
    def load_dotenv(*args, **kwargs):
        return False

# Đặt mặc định trước khi PyArrow/S3FileSystem khởi tạo để tránh lỗi checksum với SeaweedFS
os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")

REPO_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(REPO_ROOT / ".env")

DEFAULT_DATA_DIR = REPO_ROOT / "data"
DEFAULT_OUT_DIR = REPO_ROOT / "out"

PINNED_VERSIONS: Dict[str, str] = {
    "java": "17 (Eclipse Temurin / OpenJDK 17)",
    "scala": "2.12",
    "spark": "3.5.1",
    "hadoop": "3.3.4",
    "hadoop_aws": "org.apache.hadoop:hadoop-aws:3.3.4",
    "aws_java_sdk": "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "spark_sql_kafka": "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "seaweedfs": "3.71",
    "airflow": "2.9.2-python3.11",
}

SPARK_JARS_PACKAGES = ",".join([
    PINNED_VERSIONS["spark_sql_kafka"],
    PINNED_VERSIONS["hadoop_aws"],
    PINNED_VERSIONS["aws_java_sdk"],
])

TOPIC_TO_DATASET: Dict[str, str] = {
    "station.status": "station_status",
    "station.info": "station_information",
    "weather": "weather",
    "vehicle.status": "vehicle_status",
}

LEGACY_TOPIC_TO_DATASET: Dict[str, str] = {
    "gbfs.station_status": "station_status",
    "gbfs.station_information": "station_information",
    "weather.open_meteo": "weather",
}

DATASET_TO_TOPIC: Dict[str, str] = {v: k for k, v in TOPIC_TO_DATASET.items()}

ALL_DATASETS = tuple(TOPIC_TO_DATASET.values())
ALL_TOPICS = tuple(TOPIC_TO_DATASET.keys())

SYSTEM_TO_LOCATION: Dict[str, str] = {
    "citi-bike-nyc": "nyc",
    "lyft_nyc": "nyc",
    "bird-new-york": "nyc",
    "lime_new_york": "nyc",
    "veo-nyc": "nyc",
    "veo-nyq": "nyc",
    "velobixi": "montreal",
}

# Ngưỡng nghiệp vụ dùng cho data_quality và silver_to_gold (|ΔBikes| > 8 coi là xe tải điều phối)
TRUCK_DELTA_THRESHOLD = int(os.getenv("TRUCK_DELTA_THRESHOLD", "8"))
LOW_BIKE_THRESHOLD = int(os.getenv("LOW_BIKE_THRESHOLD", "2"))
LOW_DOCK_THRESHOLD = int(os.getenv("LOW_DOCK_THRESHOLD", "2"))
OFFLINE_STATION_MINUTES = int(os.getenv("OFFLINE_STATION_MINUTES", "5"))
POLL_INTERVAL_MINUTES = float(os.getenv("POLL_INTERVAL_MINUTES", "1.0"))
MAX_GAP_MINUTES_FOR_DELTA = float(os.getenv("MAX_GAP_MINUTES_FOR_DELTA", "15.0"))
WEATHER_INTERVAL_MINUTES = int(os.getenv("WEATHER_INTERVAL_MINUTES", "15"))
WEATHER_SLOTS_PER_DAY = (24 * 60) // WEATHER_INTERVAL_MINUTES
FEATURE_BUCKET_MINUTES = int(os.getenv("FEATURE_BUCKET_MINUTES", "5"))
SILVER_CHUNK_SIZE = int(os.getenv("SILVER_CHUNK_SIZE", "50000"))
BATCH_SKIP_ML_FEATURES = os.getenv("BATCH_SKIP_ML_FEATURES", "false").lower() == "true"
BATCH_SKIP_PROFILE_24H = os.getenv("BATCH_SKIP_PROFILE_24H", "false").lower() == "true"


@dataclass(frozen=True)
class S3Config:
    endpoint: str = field(default_factory=lambda: os.getenv("S3_ENDPOINT", "http://localhost:8333"))
    access_key: str = field(default_factory=lambda: os.getenv("S3_ACCESS_KEY", "minioadmin"))
    secret_key: str = field(default_factory=lambda: os.getenv("S3_SECRET_KEY", "minioadmin123"))
    region: str = field(default_factory=lambda: os.getenv("S3_REGION", "us-east-1"))
    path_style_access: bool = field(default_factory=lambda: os.getenv("S3_PATH_STYLE", "true").lower() == "true")
    ssl_enabled: bool = field(default_factory=lambda: os.getenv("S3_SSL_ENABLED", "false").lower() == "true")


@dataclass(frozen=True)
class StorageLayout:
    backend: str = field(default_factory=lambda: os.getenv("STORAGE_BACKEND", "local").lower())
    local_root: Path = field(default_factory=lambda: Path(os.getenv("LOCAL_DATA_DIR", str(DEFAULT_DATA_DIR))))
    bronze_bucket: str = field(default_factory=lambda: os.getenv("BRONZE_BUCKET", "bronze"))
    silver_bucket: str = field(default_factory=lambda: os.getenv("SILVER_BUCKET", "silver"))
    gold_bucket: str = field(default_factory=lambda: os.getenv("GOLD_BUCKET", "gold"))
    checkpoint_bucket: str = field(default_factory=lambda: os.getenv("CHECKPOINT_BUCKET", "checkpoints"))


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    consumer_group: str = field(default_factory=lambda: os.getenv("BATCH_CONSUMER_GROUP", "gbfs-batch-bronze-writer"))
    starting_offsets: str = field(default_factory=lambda: os.getenv("BATCH_STARTING_OFFSETS", "earliest"))
    trigger_interval_sec: int = field(default_factory=lambda: int(os.getenv("BRONZE_TRIGGER_SEC", "60")))
    batch_size: int = field(default_factory=lambda: int(os.getenv("BRONZE_BATCH_SIZE", "25000")))


@dataclass(frozen=True)
class ClickHouseBatchConfig:
    host: str = field(default_factory=lambda: os.getenv("CH_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(os.getenv("CH_PORT", "8123")))
    user: str = field(default_factory=lambda: os.getenv("CH_USER", "bigdata"))
    password: str = field(default_factory=lambda: os.getenv("CH_PASSWORD", "bigdata123"))
    database: str = field(default_factory=lambda: os.getenv("CH_DATABASE") or os.getenv("CH_DB", "bigdata"))
    job_name: str = field(default_factory=lambda: os.getenv("BATCH_WATERMARK_JOB", "station_flow_batch"))


@dataclass(frozen=True)
class BatchConfig:
    s3: S3Config = field(default_factory=S3Config)
    storage: StorageLayout = field(default_factory=StorageLayout)
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    clickhouse: ClickHouseBatchConfig = field(default_factory=ClickHouseBatchConfig)
    spark_master: str = field(default_factory=lambda: os.getenv("SPARK_MASTER", "local[*]"))


def load_config() -> BatchConfig:
    return BatchConfig()
