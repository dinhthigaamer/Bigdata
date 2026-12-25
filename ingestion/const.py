import os

from common.virtual_station import DEFAULT_ENABLED_SYSTEMS

SYSTEMS = [
    # Loại 22/12/2026: còn 1 xe, mốc dừng 04/12, station_status rỗng
    # {
    #     "url": "https://mds.bird.co/gbfs/v2/public/new-york/gbfs.json",
    #     "version": "2.3",
    #     "system_id": "bird-new-york",
    # },
    {
        "url": "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json",
        "version": "2.3",
        "system_id": "lyft_nyc",
        "feeds": ("station_status", "station_information"),
    },
    {
        "url": "https://data.lime.bike/api/partners/v2/gbfs/new_york/gbfs.json",
        "version": "2.2",
        "system_id": "lime_new_york",
        "feeds": ("free_bike_status", "station_status", "station_information"),
    },
    {
        "url": "https://cluster-prod.veoride.com/api/shares/name/nyc/gbfs",
        "version": "2.2",
        "system_id": "veo-nyc",
        "feeds": ("free_bike_status",),
    },
    {
        "url": "https://cluster-prod.veoride.com/api/shares/name/nyq/gbfs",
        "version": "2.2",
        "system_id": "veo-nyq",
        "feeds": ("free_bike_status",),
    },
]


def get_enabled_systems() -> list[dict]:
    """Trả về danh sách hệ thống GBFS được bật qua biến môi trường."""
    raw = os.getenv("ENABLED_SYSTEMS", ",".join(DEFAULT_ENABLED_SYSTEMS))
    enabled_ids = [item.strip() for item in raw.split(",") if item.strip()]
    print(enabled_ids)
    by_id = {s["system_id"]: s for s in SYSTEMS}
    return [by_id[sid] for sid in enabled_ids if sid in by_id]

# if __name__ == '__main__':
#     get_enabled_systems()
