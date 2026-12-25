"""
Envelope bọc mỗi bản ghi đã chuẩn hóa. Mỗi loại dữ liệu có một class riêng, tự quyết định:
  - payload là model nào,
  - topic Kafka nào,
  - key của message là gì,
  - metadata nguồn (version, last_updated, ttl) lấy từ đâu (hàm build).

Thêm loại dữ liệu mới = viết thêm một class + đưa vào AnyEnvelope.
"""
import json
from datetime import datetime, timezone
from typing import Annotated, Any, ClassVar, Literal, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

from common.schemas.station_info import StationInfo
from common.schemas.free_bike_status import FreeBikeStatus
from common.schemas.station_status import StationStatus, to_dt
from common.schemas.weather import WeatherMessage

SCHEMA_VERSION = "1.0"


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ------------------------------------------------------------------ Base
class EnvelopeBase(BaseModel):
    """Phần chung của mọi envelope."""
    model_config = ConfigDict(frozen=True)

    topic: ClassVar[str]

    schema_version: str = SCHEMA_VERSION
    record_type: str
    system_id: str
    source_version: Optional[str] = None
    source_last_updated: Optional[datetime] = None
    source_ttl: Optional[int] = None
    fetched_at: datetime = Field(default_factory=_now)
    payload: BaseModel

    def key(self) -> str:
        """Key của message Kafka. Mỗi loại tự định nghĩa."""
        raise NotImplementedError


# ------------------------------------------------------------------ RAW
class RawEnvelope(EnvelopeBase):
    """Bản sao NGUYÊN TRẠNG của một HTTP response, phục vụ phát lại (replay) về sau.

    Chủ ý KHÔNG chuẩn hóa, KHÔNG tách theo trạm/theo mốc thời gian, KHÔNG validate payload:
    một response = một message. Như vậy dữ liệu lỗi, thiếu trường hay schema lạ vẫn được
    giữ lại đầy đủ; khi sửa xong normalize/parser thì đọc lại raw và chạy lại pipeline.

    - payload: body JSON đã parse, giữ nguyên cấu trúc như nguồn trả về.
    - url: URL đã gọi (đã gồm query string, nên thời tiết không cần lưu params riêng).
    - body_sha256 / body_bytes: tính trên bytes gốc, để phát hiện trùng và kiểm tra toàn vẹn.
    - source_*: chỉ "nhìn lén" best-effort từ body; không bao giờ làm hỏng việc lưu raw.
    """
    topic: ClassVar[str] = "raw.http_response"
    record_type: Literal["raw_response"] = "raw_response"

    source_kind: str            # "gbfs" | "open-meteo" ...
    # "station_status", "station_information", "forecast" ...
    feed_name: str
    url: str
    http_status: int
    body_sha256: str
    body_bytes: int

    # body nguyên trạng (ghi đè kiểu BaseModel của lớp cha)
    payload: Any

    @classmethod
    def build(
        cls,
        *,
        system_id: str,
        source_kind: str,
        feed_name: str,
        body: Any,
        url: str,
        http_status: int,
        body_sha256: str,
        body_bytes: int,
    ):
        version = last_updated = ttl = None
        try:
            if isinstance(body, dict):
                v = body.get("version")
                version = str(v) if v is not None else None
                last_updated = to_dt(body.get("last_updated"))
                t = body.get("ttl")
                ttl = int(t) if isinstance(t, (int, float)) else None
        except Exception:
            # Dữ liệu lạ cũng phải lưu được: bỏ qua metadata thay vì ném lỗi
            version = last_updated = ttl = None

        return cls(
            system_id=system_id,
            source_kind=source_kind,
            feed_name=feed_name,
            url=url,
            http_status=http_status,
            body_sha256=body_sha256,
            body_bytes=body_bytes,
            source_version=version,
            source_last_updated=last_updated,
            source_ttl=ttl,
            payload=body,
        )

    def key(self) -> str:
        # Theo nguồn + feed: giữ thứ tự theo thời gian trong cùng partition.
        # Topic raw nên dùng retention theo thời gian, KHÔNG dùng log compaction.
        return f"{self.system_id}:{self.feed_name}"


# ------------------------------------------------------------------ GBFS
class GbfsEnvelope(EnvelopeBase):
    """Logic chung của các feed GBFS: metadata nằm ở cấp feed (version, last_updated, ttl)."""

    @classmethod
    def build(cls, feed: dict, payload: BaseModel, **kwargs):
        ttl = kwargs.get("source_ttl")
        source_version = kwargs.get("source_version")
        source_last_updated = kwargs.get("source_last_updated")
        fetched_at = kwargs.get("fetched_at")
        system_id = kwargs.get("system_id")
        
        if ttl is None: 
            ttl = feed.get("ttl")
        if source_version is None:
            source_version = str(feed.get("version", "2.2"))
        if source_last_updated is None:
            source_last_updated = feed.get("last_updated")
        if fetched_at is None:
            fetched_at = datetime.now(timezone.utc)
        if system_id is None:
            system_id = payload.system_id
            
        return cls(
            system_id=system_id,
            source_version=source_version,
            source_last_updated=to_dt(source_last_updated),
            source_ttl=ttl,
            fetched_at=fetched_at,
            payload=payload,
        )

    def key(self) -> str:
        return f"{self.system_id}:{self.payload.station_id}"


class StationStatusEnvelope(GbfsEnvelope):
    topic: ClassVar[str] = "station.status"
    record_type: Literal["station_status"] = "station_status"
    payload: StationStatus


class StationInfoEnvelope(GbfsEnvelope):
    topic: ClassVar[str] = "station.info"
    record_type: Literal["station_information"] = "station_information"
    payload: StationInfo

class FreeBikeStatusEnvelope(GbfsEnvelope):
    topic: ClassVar[str] = "vehicle.status"
    record_type: Literal["free_bike_status"] = "free_bike_status"
    payload: FreeBikeStatus

    def key(self) -> str:
        vid = self.payload.vehicle_id or self.payload.bike_id
        return f"{self.system_id}:{vid}"
    
# --------------------------------------------------------------- Weather
class WeatherEnvelope(EnvelopeBase):
    """Thời tiết: không có feed-level metadata, system_id suy ra từ location_id."""
    topic: ClassVar[str] = "weather"
    record_type: Literal["weather_message"] = "weather_message"
    payload: WeatherMessage

    @classmethod
    def build(cls, payload: WeatherMessage):
        return cls(
            system_id=f"open-meteo:{payload.location_id}",
            source_ttl=payload.interval,
            payload=payload,
        )

    def key(self) -> str:
        # (địa điểm, mốc thời gian): bản mới nhất của cùng khóa ghi đè bản cũ (forecast cập nhật)
        return f"{self.payload.location_id}:{self.payload.time:%Y%m%dT%H%M}"

# --------------------------------------------------------------- DLQ


class DlqEnvelope(EnvelopeBase):
    """Envelope lưu bản ghi không thể xử lý vào Dead Letter Queue."""

    topic: ClassVar[str] = "ingestion.dlq"
    record_type: Literal["dlq"] = "dlq"

    # Thông tin bản ghi gốc
    original_topic: str
    original_record_type: str
    original_data: Any

    # Thông tin lỗi
    error_type: str
    error_message: str
    failed_at: datetime = Field(default_factory=_now)
    retry_count: int = 0

    # DLQ không có payload nghiệp vụ
    payload: Any = None

    @classmethod
    def build(
        cls,
        original_data: Any,
        original_topic: str,
        original_record_type: str,
        system_id: str,
        error: Exception,
        retry_count: int = 0,
    ):
        return cls(
            system_id=system_id,
            original_topic=original_topic,
            original_record_type=original_record_type,
            original_data=original_data,
            error_type=type(error).__name__,
            error_message=str(error),
            retry_count=retry_count,
        )

    def key(self) -> str:
        return f"{self.system_id}:{self.original_record_type}"


# --------------------------------------------------------------- Parse
AnyEnvelope = Annotated[
    Union[StationStatusEnvelope, StationInfoEnvelope, FreeBikeStatusEnvelope,
          WeatherEnvelope, DlqEnvelope, RawEnvelope],
    Field(discriminator="record_type"),
]
_adapter = TypeAdapter(AnyEnvelope)


def parse_envelope(raw: Union[dict, str, bytes]) -> EnvelopeBase:
    """Phía nhận: JSON/dict -> đúng class envelope theo record_type, payload đã được validate."""
    obj: Any = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    major = str(obj.get("schema_version", "")).split(".")[0]
    if major != SCHEMA_VERSION.split(".")[0]:
        raise ValueError(
            f"schema_version không hỗ trợ: {obj.get('schema_version')}")
    # record_type lạ -> ValidationError (là ValueError)
    return _adapter.validate_python(obj)
