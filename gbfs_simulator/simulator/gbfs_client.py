"""Prototype gọi feed GBFS thật (v1.x / 2.x / 3.0) -> chuẩn hoá theo schemas/ -> Publisher (validate + DLQ)."""
import json
import logging
import time
import urllib.request
from collections import Counter
from datetime import datetime

log = logging.getLogger("gbfs")

# Citi Bike NYC (cùng khu vực với dữ liệu thời tiết). Có thể đổi bằng --url; nếu 404 hãy tra URL gbfs.json
# hiện hành của hệ thống trong https://github.com/MobilityData/gbfs/blob/master/systems.csv
DEFAULT_DISCOVERY_URL = "https://gbfs.citibikenyc.com/gbfs/gbfs.json"
USER_AGENT = "gbfs-prototype/1.0"
DEFAULT_FEEDS = ["station_information", "station_status", "free_bike_status"]
TARGET = {"station_information": "station_info", "station_status": "station_status",
          "free_bike_status": "vehicle_status", "vehicle_status": "vehicle_status"}
ALIAS = {"free_bike_status": "vehicle_status", "vehicle_status": "free_bike_status"}   # 2.x <-> 3.0
ID_FIELD = {"station_info": "station_id", "station_status": "station_id", "vehicle_status": "vehicle_id"}


def http_get_json(url, timeout=10, retries=3, backoff=1.0):
    last = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:                       # mạng lỗi, HTTP lỗi, JSON hỏng
            last = e
            if attempt < retries - 1:
                time.sleep(backoff * 2 ** attempt)
    raise last


def to_epoch(v):
    """GBFS 1.x/2.x dùng epoch giây, 3.0 dùng RFC 3339."""
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return int(v)
    s = str(v)
    if s.isdigit():
        return int(s)
    return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())


def localized(v):
    """GBFS 3.0: name/short_name là mảng [{text, language}]."""
    if isinstance(v, list):
        return v[0]["text"] if v else None
    return v


def _opt(out, r, key, cast):
    if r.get(key) is not None:
        out[key] = cast(r[key])


def norm_station_info(r, updated):
    out = {"station_id": str(r["station_id"]), "name": localized(r["name"]),
           "lat": r["lat"], "lon": r["lon"]}
    if r.get("short_name") is not None:
        out["short_name"] = localized(r["short_name"])
    _opt(out, r, "capacity", int)
    _opt(out, r, "region_id", str)
    _opt(out, r, "address", str)
    return out


def norm_station_status(r, updated):
    out = {"station_id": str(r["station_id"]), "num_bikes_available": r["num_bikes_available"],
           "is_installed": bool(r["is_installed"]), "is_renting": bool(r["is_renting"]),
           "is_returning": bool(r["is_returning"]),
           "last_reported": to_epoch(r.get("last_reported")) or updated}
    for k in ("num_bikes_disabled", "num_docks_available", "num_docks_disabled", "num_ebikes_available"):
        _opt(out, r, k, lambda x: x)
    return out


def norm_vehicle(r, updated):
    vid = r.get("vehicle_id", r.get("bike_id"))          # 2.x: bike_id, 3.0: vehicle_id
    if vid is None:
        raise KeyError("vehicle_id/bike_id")
    out = {"vehicle_id": str(vid), "lat": r["lat"], "lon": r["lon"],
           "is_reserved": bool(r.get("is_reserved", False)), "is_disabled": bool(r.get("is_disabled", False)),
           "last_reported": to_epoch(r.get("last_reported")) or updated}   # 2.x không có last_reported
    _opt(out, r, "vehicle_type_id", str)
    _opt(out, r, "current_range_meters", lambda x: x)
    return out


NORMALIZERS = {"station_info": norm_station_info, "station_status": norm_station_status,
               "vehicle_status": norm_vehicle}


class GbfsPoller:
    def __init__(self, discovery_url, publisher, feeds=None, lang="en", fetch=http_get_json, clock=time.time):
        self.discovery_url, self.pub, self.lang = discovery_url, publisher, lang
        self.feeds = feeds or DEFAULT_FEEDS
        self.fetch, self.clock = fetch, clock
        self.urls = None
        self.version = None
        self.seen = {}                                   # chống gửi lại bản ghi không đổi

    def discover(self):
        doc = self.fetch(self.discovery_url)
        data = doc["data"]
        feeds = data.get("feeds")                        # 3.0: data.feeds
        if feeds is None:                                # 1.x/2.x: data.<lang>.feeds
            feeds = (data.get(self.lang) or next(iter(data.values())))["feeds"]
        self.urls = {f["name"]: f["url"] for f in feeds}
        self.version = doc.get("version")
        if "system_information" in self.urls:            # lấy system_id thật (không bắt buộc)
            try:
                self.pub.system_id = str(self.fetch(self.urls["system_information"])["data"]["system_id"])
            except Exception as e:
                log.warning("Không đọc được system_information: %s", e)
        log.info("GBFS %s, feeds: %s", self.version, sorted(self.urls))

    def _handle(self, logical, r, updated, now, counts):
        idf = ID_FIELD[logical]
        try:
            value = NORMALIZERS[logical](r, updated)
        except Exception as e:                           # thiếu field, sai kiểu cơ bản
            key = str(r.get(idf)) if isinstance(r, dict) and r.get(idf) is not None else None
            self.pub.to_dlq(logical, key, r, f"{type(e).__name__}: {e}", now, "parse_error")
            counts["parse_error"] += 1
            return
        key = value[idf]
        sig = json.dumps(value, sort_keys=True)
        if self.seen.get((logical, key)) == sig:
            counts["unchanged"] += 1
            return
        self.seen[(logical, key)] = sig
        counts["sent" if self.pub.send(logical, key, value, now) else "dlq"] += 1

    def run_once(self):
        """Một vòng: discovery (lần đầu) + fetch từng feed. Trả về (counts, ttl_giây)."""
        now = int(self.clock())
        counts, ttl = Counter(), None
        if self.urls is None:
            try:
                self.discover()
            except Exception as e:
                self.pub.to_dlq("gbfs_discovery", None, {"url": self.discovery_url}, e, now, "fetch_error")
                counts["fetch_error"] += 1
                return counts, 60
        for feed in self.feeds:
            url = self.urls.get(feed) or self.urls.get(ALIAS.get(feed, ""))
            if not url:
                log.warning("Hệ thống không công bố feed %s, bỏ qua", feed)
                continue
            logical = TARGET[feed]
            try:
                doc = self.fetch(url)
            except Exception as e:
                self.pub.to_dlq(logical, None, {"url": url}, e, now, "fetch_error")
                counts["fetch_error"] += 1
                continue
            t = doc.get("ttl")
            if isinstance(t, (int, float)) and t > 0:
                ttl = t if ttl is None else min(ttl, t)
            updated = to_epoch(doc.get("last_updated"))
            data = doc.get("data", {})
            for r in data.get("stations") or data.get("vehicles") or data.get("bikes") or []:
                self._handle(logical, r, updated, now, counts)
        return counts, ttl or 60

    def run_forever(self, min_interval=5, max_cycles=None):
        n = 0
        while max_cycles is None or n < max_cycles:
            counts, ttl = self.run_once()
            n += 1
            log.info("vòng %d: %s (ttl=%ss)", n, dict(counts), ttl)
            if max_cycles is not None and n >= max_cycles:
                break
            time.sleep(max(ttl, min_interval))
