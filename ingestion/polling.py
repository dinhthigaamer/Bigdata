"""
Prototype polling GBFS (Citi Bike NYC, Bixi Montréal, ...) và thời tiết Open-Meteo.

GBFS: mỗi (hệ thống, feed) được poll theo `ttl` mà chính feed báo về, bỏ qua snapshot
trùng `last_updated`. Thời tiết: mỗi địa điểm được poll 15 phút một lần.
Mọi task tự backoff khi lỗi và đẩy envelope đã chuẩn hóa ra sink.

Cài đặt:   pip install requests "pydantic>=2"      (thêm: confluent-kafka nếu dùng Kafka)
Chạy thử:  python polling.py --once                 # poll 1 vòng, ghi JSONL vào ./out
Chạy liên tục (file):  python polling.py
Chạy với Kafka:        python -m ingestion.polling --sink kafka --kafka localhost:9092
Thu thập raw (để replay): thêm --raw, vd: python polling.py --raw
    -> lưu nguyên response HTTP (chưa chuẩn hóa) vào topic/file `raw.http_response`
Chỉ thu thập raw, không chuẩn hóa: python polling.py --raw-only
    -> mọi feed (station_status, station_information, free_bike_status) chỉ lưu raw
`free_bike_status` luôn được lưu dạng raw (chưa có schema chuẩn hóa).
Hệ thống nào thiếu một feed (vd: không có station_status) thì chỉ task của feed đó bị bỏ
qua, các feed còn lại vẫn chạy bình thường; feed thiếu được kiểm tra lại mỗi giờ.

Luồng tổng quát:
    main() -> tạo danh sách task (FeedTask / WeatherTask)
           -> mỗi task được giao cho một thread trong ThreadPoolExecutor (worker_run)
           -> worker_run -> run_task -> run_feed_task / run_weather_task
           -> hàm run_* trả về "số giây chờ" rồi main() đặt lại next_due cho task
           -> dữ liệu hợp lệ đẩy ra sink.send(), dữ liệu lỗi đẩy ra sink.send_to_dlq()
"""
import argparse
import hashlib
import logging
import os
import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import requests

from common.envelope import (StationInfoEnvelope, StationStatusEnvelope, WeatherEnvelope, FreeBikeStatusEnvelope,
                             DlqEnvelope, RawEnvelope)
from common.schemas.station_info import normalize_information
from common.schemas.station_status import normalize_status
from common.schemas.free_bike_status import normalize_free_bike
from common.virtual_station import MIN_GBFS_POLL_INTERVAL_S

from common.schemas.weather import VARIABLES, parse_weather_response
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from ingestion.const import SYSTEMS, get_enabled_systems
from ingestion.monitoring import StationCoverageTracker, detect_gbfs_schema_drift
from ingestion.replay import parse_record, parse_time, replay

log = logging.getLogger("gbfs.polling")
COVERAGE_TRACKER = StationCoverageTracker()

# feed -> (class envelope, hàm chuẩn hóa)
# Thêm feed mới (vd: free_bike_status) chỉ cần thêm một dòng vào đây.
FEEDS = {
    "station_status": (StationStatusEnvelope, normalize_status),
    "station_information": (StationInfoEnvelope, normalize_information),
    "free_bike_status": (FreeBikeStatusEnvelope, normalize_free_bike)
}

# Feed chỉ thu thập raw (chưa có schema/hàm chuẩn hóa): lưu nguyên response vào raw.http_response.
# Lưu ý: MỌI feed đều là tùy chọn, hệ thống nào thiếu feed nào thì task đó tự bỏ qua.
# RAW_ONLY_FEEDS = {"free_bike_status"}
RAW_ONLY_FEEDS = {}

# Toàn bộ feed sẽ được poll cho mỗi hệ thống
FEED_NAMES = [*FEEDS, *sorted(RAW_ONLY_FEEDS)]

# Địa điểm lấy thời tiết (location_id khớp với hệ thống GBFS cùng thành phố)
LOCATIONS = [
    {"location_id": "nyc", "latitude": 40.7128, "longitude": -74.0060},
    # {"location_id": "montreal", "latitude": 45.5017, "longitude": -73.5673},
]

WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
WEATHER_INTERVAL = 15 * 60     # giây; dữ liệu minutely_15 đổi mỗi 15 phút
WEATHER_PARAMS = {
    "current": "temperature_2m",           # cần để có current.time, current.interval
    "minutely_15": ",".join(VARIABLES),
    "past_minutely_15": 4,                 # 1 giờ quá khứ
    "forecast_minutely_15": 16,            # 4 giờ dự báo
    "timezone": "GMT",
}

# Feed gần như tĩnh (danh sách trạm, vị trí, sức chứa): chỉ lấy 1 lần mỗi lần chạy chương trình.
# Sau khi xử lý xong snapshot đầu tiên, task không được lên lịch lại.
FETCH_ONCE_FEEDS = {"station_information"}

MIN_INTERVAL = 5       # giây, dùng cho backoff khi lỗi mạng/429
MIN_GBFS_POLL_INTERVAL = int(os.getenv("MIN_GBFS_POLL_INTERVAL", str(MIN_GBFS_POLL_INTERVAL_S)))
DEFAULT_TTL = 30       # dùng khi feed không báo ttl

VEHICLE_TYPE_MAPS: dict[str, dict[str, str]] = {}
_VEHICLE_TYPE_LOCK = threading.Lock()
UNCHANGED_RETRY = 5    # snapshot chưa đổi -> hỏi lại sau ngần này giây
MAX_BACKOFF = 300      # giây, trần của thời gian backoff khi lỗi
HTTP_TIMEOUT = 10      # giây, timeout cho mỗi request HTTP
# giây, feed không có trong gbfs.json -> đọc lại index sau ngần này
MISSING_FEED_RECHECK = 3600
COVERAGE_REPORT_INTERVAL = 60.0


# ---------------------------------------------------------------- HTTP / GBFS
def get_json(session: requests.Session, url: str, params: Optional[dict] = None) -> dict:
    """Gửi GET tới `url` và trả về body dạng dict (JSON đã parse).

    - Dùng chung session để tái sử dụng kết nối TCP.
    - Ném requests.HTTPError nếu status code là 4xx/5xx (raise_for_status),
      và requests.Timeout nếu quá HTTP_TIMEOUT giây; phía gọi sẽ bắt để backoff.
    """
    return fetch_json(session, url, params)[0]


class RateLimitError(requests.HTTPError):
    """HTTP 429 Too Many Requests kèm giá trị Retry-After (giây) nếu server trả về."""

    def __init__(self, message: str, retry_after: Optional[float] = None, response=None):
        super().__init__(message, response=response)
        self.retry_after = retry_after


def _parse_retry_after(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        return max(0.0, float(value.strip()))
    except ValueError:
        return None


def fetch_json(session: requests.Session, url: str, params: Optional[dict] = None) -> tuple[dict, dict]:
    """Như get_json nhưng trả thêm metadata của response: (body, meta).

    meta gồm url thực tế đã gọi (kèm query string), status code, sha256 và kích thước
    của bytes gốc. Dùng cho thu thập raw: hash tính trên bytes gốc nên không phụ thuộc
    việc parse JSON.
    """
    r = session.get(url, params=params, timeout=HTTP_TIMEOUT)
    if r.status_code == 429:
        retry_after = _parse_retry_after(r.headers.get("Retry-After"))
        raise RateLimitError(f"429 Too Many Requests for url: {r.url}", retry_after=retry_after, response=r)
    r.raise_for_status()
    meta = {
        "url": r.url,
        "http_status": r.status_code,
        "body_sha256": hashlib.sha256(r.content).hexdigest(),
        "body_bytes": len(r.content),
    }
    return r.json(), meta


def find_feeds(index: dict) -> dict[str, str]:
    """{tên_feed: url}. Hỗ trợ GBFS v2 (data -> en -> feeds) và v3 (data -> feeds).

    `index` là nội dung file gbfs.json (file "mục lục" liệt kê URL của từng feed).
    - v3: danh sách feeds nằm ngay dưới `data`.
    - v2: feeds nằm dưới khóa ngôn ngữ; ưu tiên "en", nếu không có thì lấy ngôn ngữ đầu tiên.
    """
    data = index["data"]
    if "feeds" in data:
        feeds = data["feeds"]
    else:
        feeds = (data.get("en") or next(iter(data.values())))["feeds"]
    return {f["name"]: f["url"] for f in feeds}


# ---------------------------------------------------------------------- Sinks
class JsonlSink:
    """Sink ghi ra file JSONL (mỗi dòng là một envelope dạng JSON).

    Mỗi (topic, system_id) ghi vào một file riêng: `<out_dir>/<topic>.<system_id>.jsonl`.
    Dùng lock vì nhiều thread worker có thể ghi cùng lúc.
    """

    def __init__(self, out_dir: str):
        """Tạo thư mục đầu ra (nếu chưa có) và khởi tạo lock dùng chung giữa các thread."""
        self.dir = Path(out_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()

    def send(self, topic: str, system_id: str, records: list) -> None:
        """Ghi danh sách envelope hợp lệ vào file `<topic>.<system_id>.jsonl` (append)."""
        path = self.dir / f"{topic}.{system_id}.jsonl"
        with self.lock:
            with open(path, "a", encoding="utf-8") as f:
                for r in records:
                    f.write(r.model_dump_json() + "\n")

    def send_to_dlq(self, records: list) -> None:
        """Ghi các envelope lỗi (Dead Letter Queue) vào file DLQ riêng theo system_id."""
        with self.lock:
            for r in records:
                path = self.dir / f"{DlqEnvelope.topic}.{r.system_id}.jsonl"
                with open(path, "a", encoding="utf-8") as f:
                    f.write(r.model_dump_json() + "\n")

    def close(self) -> None:
        """Không có tài nguyên nào cần đóng (file được mở/đóng trong từng lần ghi)."""
        pass


class KafkaSink:
    """Mỗi message là một envelope; key lấy từ envelope.key() (GBFS: system_id:station_id)."""

    def __init__(self, bootstrap: str):
        """Tạo Kafka Producer kết nối tới `bootstrap` (vd: localhost:9092).

        linger.ms=50 gom message vài chục ms để gửi theo batch, nén bằng lz4 cho nhẹ băng thông.
        """
        # import muộn để file sink không cần thư viện
        from confluent_kafka import Producer
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "linger.ms": 50,
            "compression.type": "lz4",
        })

    def send(self, topic: str, system_id: str, records: list) -> None:
        """Đẩy từng envelope lên Kafka topic, rồi flush tối đa 10 giây.

        `system_id` không dùng ở đây (giữ để cùng chữ ký với JsonlSink);
        key của message do envelope.key() quyết định để cùng trạm luôn vào cùng partition.
        """
        for r in records:
            self.producer.produce(topic, key=r.key(),
                                  value=r.model_dump_json())
            # xử lý callback giao hàng, tránh đầy hàng đợi nội bộ
            self.producer.poll(0)
        self.producer.flush(10)

    def send_to_dlq(self, records: list) -> None:
        """Đẩy các envelope lỗi lên topic DLQ của Kafka."""
        for r in records:
            self.producer.produce(
                DlqEnvelope.topic,
                key=r.key(),
                value=r.model_dump_json()
            )
            self.producer.poll(0)

        self.producer.flush(10)

    def close(self) -> None:
        """Flush nốt các message còn trong hàng đợi trước khi thoát chương trình."""
        self.producer.flush(10)

# --------------------------------------------------------------------- Poller


@dataclass
class FeedTask:
    """Trạng thái poll của MỘT feed GBFS thuộc MỘT hệ thống (vd: citi-bike-nyc/station_status)."""
    system: dict
    feed_name: str
    # URL feed, lấy từ gbfs.json (discover); None = chưa biết
    url: Optional[str] = None
    next_due: float = 0.0          # time.monotonic()
    # last_updated của snapshot gần nhất đã xử lý (chống trùng)
    last_updated: object = None
    failures: int = 0              # số lần lỗi liên tiếp (dùng tính backoff)
    # True -> lưu nguyên response vào topic raw trước khi chuẩn hóa
    collect_raw: bool = False
    # True -> chỉ lưu raw, bỏ qua chuẩn hóa/DLQ (free_bike_status hoặc chế độ --raw-only)
    raw_only: bool = False

    @property
    def label(self) -> str:
        """Tên ngắn gọn dùng trong log, dạng `system_id/feed_name`."""
        return f"{self.system['system_id']}/{self.feed_name}"


@dataclass
class WeatherTask:
    """Trạng thái poll thời tiết cho MỘT địa điểm."""
    location: dict
    next_due: float = 0.0
    failures: int = 0
    # True -> lưu nguyên response vào topic raw trước khi parse
    collect_raw: bool = False

    @property
    def label(self) -> str:
        """Tên ngắn gọn dùng trong log, dạng `weather/location_id`."""
        return f"weather/{self.location['location_id']}"


def discover_vehicle_types(
    session: requests.Session,
    system_id: str,
    feeds: dict[str, str],
) -> None:
    """Tải feed vehicle_types (nếu có) để map vehicle_type_id -> form_factor."""
    vt_url = feeds.get("vehicle_types")
    if not vt_url:
        return
    try:
        body = get_json(session, vt_url)
        items = (body.get("data") or {}).get("vehicle_types") or []
        vt_map = {
            str(vt["vehicle_type_id"]): str(vt.get("form_factor") or "unknown")
            for vt in items
            if isinstance(vt, dict) and vt.get("vehicle_type_id") is not None
        }
        with _VEHICLE_TYPE_LOCK:
            VEHICLE_TYPE_MAPS[system_id] = vt_map
    except Exception as e:
        log.warning("[%s] không tải được vehicle_types: %s", system_id, e)


def discover(session: requests.Session, tasks: list, system: dict) -> None:
    """Đọc gbfs.json và gán URL feed cho mọi task của hệ thống đó.

    Một lần tải gbfs.json cập nhật URL cho tất cả FeedTask cùng `system`.
    Nếu hệ thống không cung cấp feed nào đó thì chỉ log cảnh báo (url giữ None).
    """
    index = get_json(session, system["url"])
    feeds = find_feeds(index)
    discover_vehicle_types(session, system["system_id"], feeds)
    for t in tasks:
        if isinstance(t, FeedTask) and t.system is system:
            t.url = feeds.get(t.feed_name)
            if not t.url:
                log.warning("[%s] không có feed %s",
                            system["system_id"], t.feed_name)


def capture_raw(sink, system_id: str, source_kind: str, feed_name: str,
                body: dict, meta: dict) -> bool:
    """Lưu nguyên response HTTP (chưa chuẩn hóa) vào topic raw, phục vụ replay về sau.

    - Một response = một RawEnvelope; không tách theo trạm, không validate payload.
    - Được gọi NGAY SAU khi tải thành công và TRƯỚC khi chuẩn hóa, nên dữ liệu sai định dạng
      vẫn được giữ lại (kể cả khi sau đó bị đẩy vào DLQ).
    - Không bao giờ làm hỏng luồng chính: mọi lỗi chỉ được log cảnh báo.
    - Trả về True nếu đã ghi thành công, False nếu lỗi (feed raw-only dựa vào đây để retry).
    - Tên file JSONL thay ':' bằng '-' (vd: open-meteo:nyc -> open-meteo-nyc) để hợp lệ trên Windows.
    """
    try:
        record = RawEnvelope.build(
            system_id=system_id,
            source_kind=source_kind,
            feed_name=feed_name,
            body=body,
            **meta,
        )
        sink.send(RawEnvelope.topic, system_id.replace(":", "-"), [record])
        return True
    except Exception as e:
        log.warning("[raw %s/%s] không lưu được raw: %s",
                    system_id, feed_name, e)
        return False


def count_items(feed: dict) -> Optional[int]:
    """Đếm số xe/trạm trong snapshot GBFS để log (v2: bikes/stations, v3: vehicles/stations)."""
    data = feed.get("data") or {}
    for key in ("bikes", "vehicles", "stations"):
        if isinstance(data.get(key), list):
            return len(data[key])
    return None


def worker_run(sink, task, tasks):
    """Hàm chạy trong thread của ThreadPoolExecutor.

    Mỗi lần chạy tạo một requests.Session riêng vì Session không đảm bảo thread-safe
    khi dùng chung giữa nhiều thread. Trả về số giây cần chờ trước lần poll kế tiếp.
    """
    with requests.Session() as session:
        return run_task(session, sink, task, tasks)


def run_task(session, sink, task, all_tasks: list) -> float:
    """Chạy một task (GBFS hoặc thời tiết), trả về số giây tới lần poll kế tiếp.

    Chỉ làm nhiệm vụ điều phối: chọn đúng hàm xử lý theo loại task.
    """
    if isinstance(task, WeatherTask):
        return run_weather_task(session, sink, task)
    return run_feed_task(session, sink, task, all_tasks)

def run_weather_task(session, sink, task: WeatherTask) -> float:
    """Poll thời tiết Open-Meteo cho một địa điểm, trả về số giây chờ đến lần poll sau.

    Các nhánh xử lý:
    1. Thành công: parse -> đóng gói envelope -> sink.send -> reset failures
       -> chờ WEATHER_INTERVAL (15 phút).
    2. Lỗi mạng/HTTP (RequestException): tăng failures, backoff lũy thừa
       (5s, 10s, 20s, ... tối đa MAX_BACKOFF) rồi thử lại.
    3. Lỗi parse dữ liệu (ValueError/KeyError): response đã lấy được nhưng sai định dạng
       -> gửi bản gốc vào DLQ để điều tra sau, rồi chờ bình thường (không backoff,
       vì gọi lại ngay cũng sẽ nhận cùng dữ liệu lỗi).
    """
    loc = task.location

    try:
        params = {
            **WEATHER_PARAMS,
            "latitude": loc["latitude"],
            "longitude": loc["longitude"]
        }

        data, meta = fetch_json(session, WEATHER_URL, params)

        # Lưu nguyên response trước khi parse (nếu bật --raw)
        if task.collect_raw:
            capture_raw(sink, f"open-meteo:{loc['location_id']}",
                        "open-meteo", "forecast", data, meta)

        # Parse và chuẩn hóa dữ liệu
        try:
            messages = parse_weather_response(data, loc["location_id"])
            records = [WeatherEnvelope.build(m) for m in messages]

        except (ValueError, KeyError) as e:
            task.failures += 1

            # Giữ nguyên payload gốc + thông tin lỗi để có thể replay/debug sau này
            dlq = DlqEnvelope.build(
                original_data=data,
                original_topic=WeatherEnvelope.topic,
                original_record_type="weather_message",
                system_id=f"open-meteo:{loc['location_id']}",
                error=e,
                retry_count=task.failures,
            )

            sink.send_to_dlq([dlq])

            log.error("[%s] dữ liệu không hợp lệ, đã gửi DLQ: %s",
                      task.label, e)

            return WEATHER_INTERVAL

        sink.send(WeatherEnvelope.topic, loc["location_id"], records)

        task.failures = 0

        log.info("[%s] %d bản ghi (%d observed, %d forecast)",
                 task.label, len(records),
                 sum(m.data_type == "observed" for m in messages),
                 sum(m.data_type == "forecast" for m in messages))

        return WEATHER_INTERVAL

    except RateLimitError as e:
        task.failures += 1
        backoff = e.retry_after if e.retry_after is not None else min(MAX_BACKOFF, MIN_INTERVAL * 2 ** task.failures)
        backoff = max(MIN_INTERVAL, min(MAX_BACKOFF, backoff))
        log.warning("[%s] bị giới hạn tốc độ 429 (Retry-After=%s), thử lại sau %ss",
                    task.label, e.retry_after, backoff)
        return backoff

    except (requests.RequestException, ValueError, KeyError) as e:
        task.failures += 1
        backoff = min(MAX_BACKOFF, MIN_INTERVAL * 2 ** task.failures)

        log.warning("[%s] lỗi (%s) lần %d, thử lại sau %ss",
                    task.label, e, task.failures, backoff)

        return backoff


def next_interval_for(task: FeedTask, interval: float) -> float:
    """Khoảng chờ tới lần poll kế tiếp sau khi một snapshot đã được xử lý xong.

    Feed thuộc FETCH_ONCE_FEEDS trả về vô cực: main() tính next_due = now + inf
    nên task không bao giờ đến hạn nữa. Feed khác chờ theo ttl như bình thường.
    """
    if task.feed_name in FETCH_ONCE_FEEDS:
        log.info("[%s] đã lấy xong, không poll lại", task.label)
        return float("inf")
    return interval


def run_feed_task(session, sink, task: FeedTask, all_tasks: list) -> float:
    """Poll một feed GBFS, trả về số giây chờ đến lần poll sau.

    Các bước:
    1. Nếu chưa có URL feed -> discover() đọc gbfs.json để lấy.
    2. Tải feed, đọc `ttl` (khoảng thời gian feed khuyến nghị poll lại); không nhỏ hơn MIN_INTERVAL.
    3. Nếu `last_updated` trùng snapshot trước -> bỏ qua, hỏi lại sau UNCHANGED_RETRY giây.
    4. Chuẩn hóa từng bản ghi và đóng gói envelope:
       - Thành công: sink.send, cập nhật last_updated, reset failures, chờ theo ttl.
       - Dữ liệu sai định dạng: gửi bản gốc vào DLQ, đánh dấu snapshot đã xử lý
         (tránh gửi DLQ lặp lại cho cùng snapshot), chờ theo ttl.
    5. Lỗi mạng/HTTP: backoff lũy thừa; sau 3 lần lỗi liên tiếp thì xóa url để lần sau
       discover lại (phòng trường hợp URL feed đã đổi).
    6. Lỗi khi lấy/đọc feed mà chưa có payload hợp lệ (vd: feed không tồn tại): chỉ backoff.
    """
    system_id = task.system["system_id"]
    if COVERAGE_TRACKER is not None:
        COVERAGE_TRACKER.set_feed_type(
            system_id,
            "vehicle" if task.feed_name == "free_bike_status" else "station",
        )

    try:
        if not task.url:
            discover(session, all_tasks, task.system)

            if not task.url:
                # Hệ thống không cung cấp feed này (vd: hệ thống dock-less không có
                # station_status). Không coi là lỗi: bỏ qua, các feed khác vẫn chạy,
                # và thỉnh thoảng đọc lại gbfs.json phòng khi feed xuất hiện sau.
                log.info("[%s] hệ thống không có feed này, bỏ qua (kiểm tra lại sau %ss)",
                         task.label, MISSING_FEED_RECHECK)
                return MISSING_FEED_RECHECK

        feed, meta = fetch_json(session, task.url)

        # ttl do feed tự báo; nếu thiếu/sai kiểu thì dùng DEFAULT_TTL, không nhỏ hơn MIN_GBFS_POLL_INTERVAL
        ttl = feed.get("ttl")
        interval = max(
            MIN_GBFS_POLL_INTERVAL,
            ttl if isinstance(ttl, (int, float)) else DEFAULT_TTL,
        )

        # Bỏ qua snapshot trùng để không ghi dữ liệu lặp
        last_updated = feed.get("last_updated")

        if last_updated is not None and last_updated == task.last_updated:
            log.debug("[%s] chưa có snapshot mới", task.label)
            return UNCHANGED_RETRY

        fetched_at = datetime.now(timezone.utc)

        # Feed chỉ thu thập raw: lưu nguyên response, không chuẩn hóa, không DLQ
        if task.raw_only:
            if not capture_raw(sink, system_id, "gbfs", task.feed_name, feed, meta):
                # Chưa lưu được -> không đánh dấu đã xử lý, backoff rồi thử lại snapshot này
                task.failures += 1
                return min(MAX_BACKOFF, MIN_INTERVAL * 2 ** task.failures)

            task.last_updated = last_updated
            task.failures = 0
            log.info("[%s] đã lưu raw (%s mục, last_updated=%s, ttl=%ss)",
                     task.label, count_items(feed), last_updated, interval)
            return next_interval_for(task, interval)

        envelope_cls, normalize = FEEDS[task.feed_name]
        
        # Lưu nguyên snapshot mới (sau dedupe, trước chuẩn hóa) nếu bật --raw
        if task.collect_raw:
            capture_raw(sink, system_id, "gbfs", task.feed_name, feed, meta)

        # Kiểm tra thay đổi schema GBFS trước khi chuẩn hóa
        drift = detect_gbfs_schema_drift(task.feed_name, feed)
        if drift["has_drift"]:
            log.warning("[%s] phát hiện đổi schema GBFS (missing=%s, version=%s)",
                        task.label, drift["missing_fields"], drift["version"])

        # Chuẩn hóa dữ liệu
        try:
            if task.feed_name == "free_bike_status":
                with _VEHICLE_TYPE_LOCK:
                    vt_map = dict(VEHICLE_TYPE_MAPS.get(system_id, {}))
                normalized = list(normalize(feed, system_id, vehicle_type_map=vt_map))
            else:
                normalized = list(normalize(feed, system_id))
            records = [
                envelope_cls.build(feed, m)
                for m in normalized
            ]

        except (ValueError, KeyError) as e:
            task.failures += 1
            if COVERAGE_TRACKER is not None:
                COVERAGE_TRACKER.record_error(system_id, str(e))

            dlq = DlqEnvelope.build(
                original_data=feed,
                original_topic=envelope_cls.topic,
                original_record_type=task.feed_name,
                system_id=system_id,
                error=e,
                retry_count=task.failures,
            )

            sink.send_to_dlq([dlq])

            # Đánh dấu snapshot này đã xử lý để không gửi DLQ lặp lại
            task.last_updated = last_updated
            task.failures = 0

            log.error("[%s] dữ liệu không hợp lệ, đã gửi DLQ: %s",
                      task.label, e)

            return next_interval_for(task, interval)

        sink.send(envelope_cls.topic, system_id, records)

        if COVERAGE_TRACKER is not None:
            if task.feed_name == "station_information":
                station_ids = [getattr(m, "station_id", None) for m in normalized]
                COVERAGE_TRACKER.update_information(system_id, station_ids)
            elif task.feed_name == "station_status":
                station_ids = [getattr(m, "station_id", None) for m in normalized]
                cov = COVERAGE_TRACKER.update_status(
                    system_id,
                    station_ids,
                    last_updated=last_updated,
                    fetched_at=fetched_at,
                )
                if cov.expected_stations:
                    log.info("[%s] độ phủ trạm: %d/%d (%.2f%%)",
                             task.label, len(cov.reported_stations), len(cov.expected_stations), cov.coverage_pct)
            elif task.feed_name == "free_bike_status":
                COVERAGE_TRACKER.update_vehicles(
                    system_id,
                    count=len(normalized),
                    feed_last_updated=last_updated,
                    fetched_at=fetched_at,
                )

        task.last_updated = last_updated
        task.failures = 0

        log.info("[%s] %d bản ghi (last_updated=%s, ttl=%ss)",
                 task.label, len(records), last_updated, interval)

        return next_interval_for(task, interval)

    except RateLimitError as e:
        task.failures += 1
        if COVERAGE_TRACKER is not None:
            COVERAGE_TRACKER.record_error(system_id, str(e), is_rate_limit=True)
        backoff = e.retry_after if e.retry_after is not None else min(MAX_BACKOFF, MIN_INTERVAL * 2 ** task.failures)
        backoff = max(MIN_INTERVAL, min(MAX_BACKOFF, backoff))
        log.warning("[%s] bị giới hạn tốc độ 429 (Retry-After=%s), thử lại sau %ss",
                    task.label, e.retry_after, backoff)
        return backoff

    except requests.RequestException as e:
        task.failures += 1
        if COVERAGE_TRACKER is not None:
            COVERAGE_TRACKER.record_error(system_id, str(e), is_rate_limit=False)
        backoff = min(MAX_BACKOFF, MIN_INTERVAL * 2 ** task.failures)

        # Lỗi liên tiếp nhiều lần -> có thể URL đã đổi, buộc discover lại từ gbfs.json
        if task.failures >= 3:
            task.url = None

        log.warning("[%s] lỗi (%s) lần %d, thử lại sau %ss",
                    task.label, e, task.failures, backoff)

        return backoff

    except (ValueError, KeyError) as e:
        # Lỗi lấy hoặc đọc feed, chưa có payload hợp lệ để đưa vào DLQ
        task.failures += 1
        if COVERAGE_TRACKER is not None:
            COVERAGE_TRACKER.record_error(system_id, str(e), is_rate_limit=False)
        backoff = min(MAX_BACKOFF, MIN_INTERVAL * 2 ** task.failures)

        log.warning("[%s] lỗi (%s) lần %d, thử lại sau %ss",
                    task.label, e, task.failures, backoff)

        return backoff

def replay_worker(sink, record: dict) -> None:
    """Xử lý một bản ghi raw trong thread worker: parse thành envelope và đẩy ra sink."""
    try:
        envelopes = parse_record(record)
        if not envelopes:
            return
        sink.send(envelopes[0].topic, envelopes[0].system_id, envelopes)
        log.debug("[replay] đã gửi %d bản ghi (%s/%s)",
                  len(envelopes), envelopes[0].topic, envelopes[0].system_id)
    except Exception:
        log.exception("[replay] lỗi khi xử lý bản ghi")


def export_coverage_report(output_path: Optional[str]) -> None:
    """Export source health and print a compact table when reporting is enabled."""
    if not output_path:
        return
    try:
        path = COVERAGE_TRACKER.export_report(output_path)
        log.info("Đã xuất báo cáo độ phủ nguồn: %s\n%s", path, COVERAGE_TRACKER.format_table())
    except (OSError, TypeError, ValueError) as e:
        log.error("Không thể xuất báo cáo độ phủ nguồn %s: %s", output_path, e)


def run_replay(executor: ThreadPoolExecutor, sink, args, stop: threading.Event,
               max_pending: int = 32) -> None:
    """Chế độ replay: đọc các file raw JSONL theo thứ tự thời gian và đẩy qua ThreadPoolExecutor."""
    raw_dir = Path(args.raw_dir)
    paths = sorted(
        list(raw_dir.glob("raw.http_response.*.jsonl"))
        + list(raw_dir.glob("*.open_meteo.nyc.jsonl"))
    )
    if not paths:
        raise SystemExit(f"Không tìm thấy file JSONL trong {args.raw_dir}")

    log.info("[replay] tìm thấy %d file JSONL trong %s", len(paths), raw_dir)

    pending = set()
    submitted = 0

    for record in replay(
        paths,
        systems=set(args.system) if args.system else None,
        start=args.start,
        end=args.end,
        speed=args.speed,
        max_gap=args.max_gap,
    ):
        if stop.is_set():
            break

        pending.add(executor.submit(replay_worker, sink, record))
        submitted += 1

        if len(pending) >= max_pending:
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                future.result()

    for future in pending:
        future.result()

    log.info("[replay] hoàn tất, đã xử lý %d bản ghi raw", submitted)
    
def main() -> None:
    """Điểm vào chương trình: đọc tham số, dựng task, chạy vòng lặp lập lịch.

    - Chọn sink (file hoặc Kafka) theo --sink.
    - Tạo task: mỗi (hệ thống GBFS x feed) một FeedTask, mỗi địa điểm một WeatherTask.
    - Bắt SIGINT/SIGTERM để dừng êm (đặt cờ `stop`).
    - Chế độ --once: chạy mỗi task đúng 1 lần song song rồi thoát.
    - Chế độ liên tục: vòng lặp 0.1s kiểm tra task nào đến hạn (next_due) và chưa chạy
      thì giao cho thread pool; task nào xong thì đặt next_due = bây giờ + số giây
      hàm run_* trả về. Task lỗi bất ngờ (exception) sẽ thử lại sau 5 giây.
    - finally: luôn đóng sink (flush Kafka) khi thoát.
    """
    ap = argparse.ArgumentParser(
        description="Polling GBFS + thời tiết prototype")
    ap.add_argument("--raw", action="store_true",
                    help="lưu thêm nguyên response HTTP (chưa chuẩn hóa) vào raw.http_response để replay")
    ap.add_argument("--raw-only", action="store_true",
                    help="chỉ lưu raw cho mọi feed GBFS, không chuẩn hóa (free_bike_status luôn là raw)")
    ap.add_argument("--sink", choices=["file", "kafka"], default="file")
    ap.add_argument("--out-dir", default="data/raw1")
    ap.add_argument("--kafka", default="localhost:9092",
                    help="bootstrap servers")
    ap.add_argument("--once", action="store_true",
                    help="poll mỗi task đúng 1 lần rồi thoát")
    ap.add_argument("--coverage-report", default=None,
                    help="xuất báo cáo JSON độ phủ/sức khỏe nguồn (và cập nhật mỗi 60 giây khi chạy liên tục)")
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--replay", action="store_true",
                    help="chạy ở chế độ replay từ các file raw JSONL")
    ap.add_argument("--raw-dir", default="data/raw1",
                    help="thư mục chứa các file JSONL khi chạy --replay")
    ap.add_argument("--system", action="append",
                    help="lọc theo system_id khi chạy --replay (có thể khai báo nhiều lần)")
    ap.add_argument("--start", type=parse_time,
                    help="thời điểm bắt đầu replay (ISO-8601)")
    ap.add_argument("--end", type=parse_time,
                    help="thời điểm kết thúc replay (ISO-8601)")
    ap.add_argument("--speed", type=float, default=0,
                    help="tốc độ replay: 0 = nhanh nhất; 1 = thời gian thực; 10 = nhanh gấp 10 lần")
    ap.add_argument("--max-gap", type=float, default=None,
                    help="thời gian chờ tối đa giữa hai bản ghi khi replay (giây)")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    sink = KafkaSink(
        args.kafka) if args.sink == "kafka" else JsonlSink(args.out_dir)
    session = requests.Session()
    session.headers["User-Agent"] = "gbfs-polling-prototype/0.1"

    tasks = []
    for s in get_enabled_systems():
        for name in s.get("feeds", FEED_NAMES):
            raw_only = args.raw_only or name in RAW_ONLY_FEEDS
            tasks.append(FeedTask(system=s, feed_name=name,
                                  collect_raw=args.raw or raw_only,
                                  raw_only=raw_only))
    tasks += [WeatherTask(location=loc, collect_raw=args.raw)
              for loc in LOCATIONS] 

    # Nhận Ctrl+C / kill -> set cờ stop để vòng lặp thoát êm thay vì chết đột ngột
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    MAX_WORKERS = 8

    try:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            if args.replay:
                run_replay(executor, sink, args, stop)
            elif args.once:
                # Chạy mỗi task 1 lần song song, đợi tất cả xong (result() sẽ ném lại exception nếu có)
                futures = [
                    executor.submit(worker_run, sink, t, tasks)
                    for t in tasks
                ]

                for future in futures:
                    future.result()
                export_coverage_report(args.coverage_report)

            else:
                running = {}   # future -> task đang chạy, để không submit trùng cùng một task
                next_coverage_report = time.monotonic()

                while not stop.is_set():
                    now = time.monotonic()

                    if args.coverage_report and now >= next_coverage_report:
                        export_coverage_report(args.coverage_report)
                        next_coverage_report = now + COVERAGE_REPORT_INTERVAL

                    # 1) Giao việc: task đến hạn và chưa có thread nào đang chạy nó
                    for task in tasks:
                        if any(t is task for t in running.values()):
                            continue

    
                        if task.next_due <= now:
                            future = executor.submit(
                                worker_run, sink, task, tasks
                            )
                            running[future] = task

                    # 2) Thu kết quả: task xong thì đặt lịch cho lần poll kế tiếp
                    for future, task in list(running.items()):
                        if future.done():
                            del running[future]

                            try:
                                interval = future.result()
                                task.next_due = time.monotonic() + interval
                            except Exception:
                                log.exception("Task failed")
                                task.next_due = time.monotonic() + 5

                    # Nghỉ 0.1s (hoặc thoát ngay khi có tín hiệu dừng) để không chiếm CPU
                    stop.wait(0.1)

    finally:
        export_coverage_report(args.coverage_report)
        sink.close()
        log.info("Đã dừng.")

if __name__ == "__main__":
    main()
