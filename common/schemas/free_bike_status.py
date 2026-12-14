import logging
from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import BaseModel, Field, model_validator

log = logging.getLogger(__name__)


class FreeBikeStatus(BaseModel):
    system_id: str
    bike_id: str

    snapshot_ts: datetime
    last_reported: Optional[datetime] = None

    lat: Optional[float] = Field(default=None, ge=-90, le=90)
    lon: Optional[float] = Field(default=None, ge=-180, le=180)

    is_reserved: bool
    is_disabled: bool

    vehicle_type_id: Optional[str] = None
    current_range_meters: Optional[float] = Field(default=None, ge=0)

    station_id: Optional[str] = None
    pricing_plan_id: Optional[str] = None

    extra: dict[str, Any] = Field(default_factory=dict)

    source_version: str
    ingest_ts: datetime

    @model_validator(mode="after")
    def validate_location_or_station(self):
        has_coordinates = self.lat is not None and self.lon is not None
        has_station = self.station_id is not None

        if (self.lat is None) != (self.lon is None):
            raise ValueError(
                "Both 'lat' and 'lon' must be provided together."
            )

        if not has_coordinates and not has_station:
            raise ValueError(
                "Either both 'lat' and 'lon', or 'station_id' must be provided."
            )

        return self


CORE = {
    "bike_id",
    "lat",
    "lon",
    "is_reserved",
    "is_disabled",
    "vehicle_type_id",
    "last_reported",
    "current_range_meters",
    "station_id",
    "pricing_plan_id",
}


def to_dt(v):
    """v2: số giây POSIX; v3: chuỗi ISO 8601. Giá trị 0/rỗng -> None."""
    if v is None or isinstance(v, bool):
        return None

    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v, tz=timezone.utc) if v > 86400 else None

    return datetime.fromisoformat(str(v).replace("Z", "+00:00"))


def normalize_free_bike(
    feed: dict,
    system_id: str,
) -> list[FreeBikeStatus]:

    ver = str(feed.get("version", "2.2"))
    now = datetime.now(timezone.utc)
    snap = to_dt(feed.get("last_updated")) or now

    out, skipped = [], 0

    for b in feed["data"]["bikes"]:
        try:
            out.append(FreeBikeStatus(
                system_id=system_id,
                bike_id=str(b["bike_id"]),

                snapshot_ts=snap,
                last_reported=to_dt(b.get("last_reported")),

                lat=b.get("lat"),
                lon=b.get("lon"),

                is_reserved=bool(b["is_reserved"]),
                is_disabled=bool(b["is_disabled"]),

                vehicle_type_id=b.get("vehicle_type_id"),
                current_range_meters=b.get("current_range_meters"),

                station_id=b.get("station_id"),
                pricing_plan_id=b.get("pricing_plan_id"),

                extra={k: v for k, v in b.items() if k not in CORE},

                source_version=ver,
                ingest_ts=now,
            ))

        except (KeyError, TypeError, ValueError) as e:
            skipped += 1
            log.debug(
                "[%s] bỏ qua free_bike_status lỗi: %s",
                system_id,
                e,
            )

    if skipped:
        log.warning(
            "[%s] free_bike_status: bỏ qua %d bản ghi lỗi",
            system_id,
            skipped,
        )

    return out
