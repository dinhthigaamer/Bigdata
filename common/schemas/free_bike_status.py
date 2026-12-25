import logging
from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import BaseModel, Field, model_validator

from common.virtual_station import get_operator

log = logging.getLogger(__name__)


class FreeBikeStatus(BaseModel):
    system_id: str
    operator: str = ""
    bike_id: str
    vehicle_id: Optional[str] = None
    vehicle_type: str = "unknown"

    snapshot_ts: datetime
    feed_last_updated: Optional[datetime] = None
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

    @model_validator(mode="before")
    @classmethod
    def sync_vehicle_and_bike_id(cls, data: Any) -> Any:
        if isinstance(data, dict):
            copied = dict(data)
            if copied.get("bike_id") is None and copied.get("vehicle_id") is not None:
                copied["bike_id"] = str(copied["vehicle_id"])
            if copied.get("vehicle_id") is None and copied.get("bike_id") is not None:
                copied["vehicle_id"] = str(copied["bike_id"])
            return copied
        return data

    @model_validator(mode="after")
    def validate_location_or_station(self):
        if self.vehicle_id is None:
            self.vehicle_id = self.bike_id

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
    "vehicle_id",
    "vehicle_type",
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

EXCLUDED_EXTRA_KEYS = {"rental_uris"}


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
    vehicle_type_map: Optional[dict[str, str]] = None,
) -> list[FreeBikeStatus]:

    ver = str(feed.get("version", "2.2"))
    now = datetime.now(timezone.utc)
    feed_last_updated = to_dt(feed.get("last_updated"))
    snap = feed_last_updated or now
    operator = get_operator(system_id)

    data = feed.get("data") or {}
    items = (
        data.get("bikes")
        if data.get("bikes") is not None
        else (data.get("vehicles") or [])
    )

    out, skipped = [], 0

    for b in items:
        try:
            vid = b.get("bike_id") or b.get("vehicle_id")
            if vid is None or str(vid) == "":
                raise KeyError("bike_id/vehicle_id")
            vid_str = str(vid)

            vtid = b.get("vehicle_type_id")
            vtid_str = str(vtid) if vtid is not None else None
            if vehicle_type_map and vtid_str is not None and vtid_str in vehicle_type_map:
                vtype = str(vehicle_type_map[vtid_str])
            elif b.get("vehicle_type"):
                vtype = str(b["vehicle_type"])
            else:
                vtype = "unknown"

            out.append(FreeBikeStatus(
                system_id=system_id,
                operator=operator,
                bike_id=vid_str,
                vehicle_id=vid_str,
                vehicle_type=vtype,

                snapshot_ts=snap,
                feed_last_updated=feed_last_updated,
                last_reported=to_dt(b.get("last_reported")) or feed_last_updated,

                lat=b.get("lat"),
                lon=b.get("lon"),

                is_reserved=bool(b["is_reserved"]),
                is_disabled=bool(b["is_disabled"]),

                vehicle_type_id=vtid_str,
                current_range_meters=b.get("current_range_meters"),

                station_id=b.get("station_id"),
                pricing_plan_id=b.get("pricing_plan_id"),

                extra={
                    k: v
                    for k, v in b.items()
                    if k not in CORE and k not in EXCLUDED_EXTRA_KEYS
                },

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
