"""Shared constants and pure helper functions for H3 virtual stations."""
import math
from typing import Optional

H3_RESOLUTION: int = 8
DEPOT_LAT: float = 40.9056
DEPOT_LON: float = -73.8346
DEPOT_EXCLUDE_RADIUS_M: float = 100.0
LOW_BATTERY_RANGE_M: float = 5000.0
VIRTUAL_ALERT_MIN_TYPICAL_BIKES: int = 10
LIME_BRONX_LAT_SPLIT: float = 40.79
MIN_GBFS_POLL_INTERVAL_S: int = 60

SYSTEM_OPERATOR: dict[str, str] = {
    "lyft_nyc": "citibike",
    "veo-nyc": "veo",
    "veo-nyq": "veo",
    "lime_new_york": "lime",
    "bird-new-york": "bird",
    "velobixi": "bixi",
}

VEO_SYSTEM_DISTRICT: dict[str, str] = {
    "veo-nyc": "Bronx",
    "veo-nyq": "Queens",
}

DEFAULT_ENABLED_SYSTEMS: tuple[str, ...] = ("lyft_nyc", "lime_new_york", "veo-nyc", "veo-nyq")

_EARTH_RADIUS_M: float = 6371000.0
_HEX_CHARS = frozenset("0123456789abcdefABCDEF")


def get_operator(system_id: str) -> str:
    """Return canonical operator name for a GBFS system_id."""
    return SYSTEM_OPERATOR.get(system_id, system_id)


def make_virtual_station_id(system_id: str, h3_cell: str) -> str:
    """Build virtual station_id in `<system_id>:<h3_cell>` format."""
    return f"{system_id}:{h3_cell}"


def is_virtual_station_id(
    station_id: str, system_id: Optional[str] = None
) -> bool:
    """Return True if station_id matches a virtual station identifier."""
    if not station_id:
        return False
    if system_id is not None and station_id.startswith(f"{system_id}:"):
        return True
    if ":" in station_id:
        _, suffix = station_id.split(":", 1)
        if len(suffix) == 15 and all(ch in _HEX_CHARS for ch in suffix):
            return True
    return False


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate great-circle distance in meters between two WGS84 points."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * _EARTH_RADIUS_M * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def is_in_depot(lat: float, lon: float) -> bool:
    """Return True if coordinates fall within the excluded depot radius."""
    return haversine_m(lat, lon, DEPOT_LAT, DEPOT_LON) <= DEPOT_EXCLUDE_RADIUS_M


def is_vehicle_available(
    is_disabled: bool,
    is_reserved: bool,
    current_range_meters: Optional[float],
) -> bool:
    """Return True if a dockless vehicle is available for rent."""
    return (
        (not is_disabled)
        and (not is_reserved)
        and (current_range_meters is None or current_range_meters > 0)
    )


def is_low_battery_range(current_range_meters: Optional[float]) -> bool:
    """Return True if remaining range is strictly between 0 and LOW_BATTERY_RANGE_M."""
    return (
        current_range_meters is not None
        and 0 < current_range_meters < LOW_BATTERY_RANGE_M
    )


def resolve_virtual_station_district(system_id: str, lat: float) -> str:
    """Resolve NYC borough/district name for a virtual station."""
    if system_id in VEO_SYSTEM_DISTRICT:
        return VEO_SYSTEM_DISTRICT[system_id]
    if system_id == "lime_new_york":
        return "Bronx" if lat >= LIME_BRONX_LAT_SPLIT else "Queens"
    return "Không rõ"
