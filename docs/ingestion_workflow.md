# Quy Trình Thu Thập & Mô Phỏng Dữ Liệu (Ingestion & GBFS Simulator Workflow)

Tầng thu thập dữ liệu trong repository gồm **hai nhánh độc lập nhưng dùng chung tầng Envelope (`common/envelope.py`)**:
1. **Nhánh 1 — Live Ingestion & Replay (`common/` + `ingestion/`)**: Poll các API công khai thực tế (GBFS & Open-Meteo), chuẩn hóa bằng Pydantic v2, lưu raw HTTP response (tùy chọn) và phát lại dữ liệu từ JSONL.
2. **Nhánh 2 — GBFS Simulator & Prototype (`gbfs_simulator/`)**: Mô phỏng quy mô lớn (2.000 trạm, 150 xe tự do, thời tiết, 3 kịch bản sự cố) bằng mô hình toán học, kiểm soát tốc độ qua Token Bucket, kiểm định bằng JSON Schema Draft 2020-12, kèm `gbfs_prototype.py` để poll thử feed GBFS thật.

---

## 1. Tầng Chuẩn Hóa & Data Contract (`common/`)

### 1.1. Cấu trúc thư mục `common/`
- `common/envelope.py`: Định nghĩa `EnvelopeBase`, `RawEnvelope`, `GbfsEnvelope`, `StationStatusEnvelope`, `StationInfoEnvelope`, `WeatherEnvelope`, `DlqEnvelope`, và hàm `parse_envelope()`.
- `common/schemas/station_info.py`: Pydantic model `StationInfo` và hàm `normalize_information()`.
- `common/schemas/station_status.py`: Pydantic models `StationStatus`, `VehicleCount`, hàm `to_dt()` và `normalize_status()`.
- `common/schemas/weather.py`: Pydantic model `WeatherMessage` và hàm `parse_weather_response()`.
- `common/schemas/free_bike_status.py`: Hiện là **file rỗng** (0 byte); feed `free_bike_status` trong `ingestion/polling.py` hiện chỉ được thu thập dưới dạng `RawEnvelope`.

### 1.2. Chuẩn hóa đa phiên bản GBFS & Open-Meteo
1. **`normalize_information(feed: dict, system_id: str)`** (`common/schemas/station_info.py`):
   - Đọc `feed["data"]["stations"]`.
   - Hỗ trợ tên trạm đa phiên bản qua `text_of(value)`: GBFS v2 trả về `str`, GBFS v3 trả về mảng `[{"text": ..., "language": ...}]` (lấy phần tử đầu tiên).
   - Các trường cốt lõi (`CORE`: `station_id`, `name`, `short_name`, `lat`, `lon`, `capacity`, `region_id`, `is_charging`) map thẳng vào `StationInfo`; mọi trường mở rộng khác (như `address`, `rental_uris`) được giữ lại trong dict `extra`.
   - Bản ghi lỗi (`KeyError`, `TypeError`, `ValueError`/`ValidationError`) bị bỏ qua cục bộ (`skipped += 1`) để không làm hỏng cả feed.
2. **`normalize_status(feed: dict, system_id: str)`** (`common/schemas/station_status.py`):
   - Hàm `to_dt(v)` quy chuẩn hóa thời gian về UTC: GBFS v2 dùng số giây POSIX (`v > 86400`, tránh giá trị `0` hoặc `86400` giả như ở một số feed Lyft thành `None`), GBFS v3 dùng chuỗi ISO-8601 (`"Z"` $\rightarrow$ `"+00:00"`).
   - `snapshot_ts` lấy từ `feed.get("last_updated")` (fallback về `now`), `ingest_ts` là thời điểm chuẩn hóa UTC.
   - Ràng buộc `ge=0` trên số xe/chỗ trống; danh sách `vehicle_types_available` được parse thành `list[VehicleCount]`.
3. **`parse_weather_response(data: dict, location_id: str)`** (`common/schemas/weather.py`):
   - Đọc `utc_offset_seconds` từ response thay vì giả định UTC (`_to_utc()`).
   - Đọc mảng `minutely_15` gồm 10 biến `VARIABLES` (`temperature_2m`, `relative_humidity_2m`, `precipitation`, `rain`, `snowfall`, `wind_speed_10m`, `wind_direction_10m`, `wind_gusts_10m`, `visibility`, `weather_code`), tất cả đều `Optional` vì Open-Meteo có thể trả `null`.
   - Phân loại `data_type`: mốc `weather_time <= current["time"]` là `"observed"`, mốc sau đó là `"forecast"`.

### 1.3. Kiến trúc Envelope (`common/envelope.py`)
Mọi message đẩy ra Kafka hoặc JSONL đều kế thừa `EnvelopeBase` (`frozen=True`):

| Class | `record_type` | `topic` (`ClassVar`) | `key()` | Payload |
| :--- | :--- | :--- | :--- | :--- |
| `StationStatusEnvelope` | `"station_status"` | `"station.status"` | `f"{system_id}:{station_id}"` | `StationStatus` |
| `StationInfoEnvelope` | `"station_information"` | `"station.info"` | `f"{system_id}:{station_id}"` | `StationInfo` |
| `WeatherEnvelope` | `"weather_message"` | `"weather"` | `f"{location_id}:{time:%Y%m%dT%H%M}"` | `WeatherMessage` |
| `RawEnvelope` | `"raw_response"` | `"raw.http_response"` | `f"{system_id}:{feed_name}"` | `Any` (HTTP JSON gốc) + `body_sha256`, `body_bytes` |
| `DlqEnvelope` | `"dlq"` | `"ingestion.dlq"` | `f"{system_id}:{original_record_type}"` | `None` (chứa `original_data`, `error_type`, `error_message`, `retry_count`) |

Hàm `parse_envelope(raw)` kiểm tra major version của `schema_version` phải khớp `SCHEMA_VERSION = "1.0"` và dùng Pydantic `TypeAdapter(Annotated[Union[...], Field(discriminator="record_type")])` để deserialize tự động về đúng class.

---

## 2. Nhánh Live Ingestion (`ingestion/`)

### 2.1. Cấu hình nguồn dữ liệu
- **GBFS Systems (`ingestion/const.py` — `SYSTEMS`)**: 5 hệ thống đang bật (`bird-new-york`, `lyft_nyc`, `lime_new_york`, `veo-nyc`, `veo-nyq`) và 1 hệ thống đang comment (`velobixi`).
- **Feed polled (`ingestion/polling.py`)**:
  - `FEEDS`: `station_status`, `station_information` (chuẩn hóa).
  - `RAW_ONLY_FEEDS`: `{"free_bike_status"}` (luôn lưu raw).
  - `FETCH_ONCE_FEEDS`: `{"station_information"}` (chỉ lấy 1 lần mỗi lần chạy vì trả về `float("inf")` ở `next_interval_for()`).
- **Thời tiết (`LOCATIONS` trong `ingestion/polling.py`)**: `nyc` `(40.7128, -74.0060)` và `montreal` `(45.5017, -73.5673)`, gọi `https://api.open-meteo.com/v1/forecast` mỗi `WEATHER_INTERVAL = 900s` (15 phút), lấy `past_minutely_15=4` (1 giờ quá khứ) và `forecast_minutely_15=16` (4 giờ dự báo).

### 2.2. Chuỗi thực thi trong `ingestion/polling.py`
1. `main()` khởi tạo `Sink` (`KafkaSink` hoặc `JsonlSink`) và danh sách task: mỗi cặp `(system, feed_name)` tạo 1 `FeedTask`, mỗi địa điểm tạo 1 `WeatherTask`.
2. Đăng ký signal `SIGINT`/`SIGTERM` qua `stop = threading.Event()`.
3. Khởi tạo `ThreadPoolExecutor(max_workers=8)`.
   - Nếu `--once`: submit toàn bộ task 1 lần và đợi `future.result()`.
   - Nếu chạy liên tục: vòng lặp 0.1s (`stop.wait(0.1)`) kiểm tra task nào không có trong `running` và `task.next_due <= time.monotonic()` thì submit `worker_run(sink, task, tasks)`.
4. `worker_run()` tạo một `requests.Session()` riêng cho mỗi lần chạy (vì `requests.Session` không thread-safe) và gọi `run_task()`.
5. **`run_feed_task()`**:
   - Nếu `task.url is None`: gọi `discover()` tải `gbfs.json` và dùng `find_feeds()` (hỗ trợ cả GBFS v3 `data.feeds` và v2 `data.en.feeds`). Nếu hệ thống không có feed này, trả về `MISSING_FEED_RECHECK = 3600s`.
   - Gọi `fetch_json()` (`timeout=10s`, tính `body_sha256` và `body_bytes`).
   - Đọc `ttl`, tính `interval = max(MIN_INTERVAL=5, ttl or DEFAULT_TTL=60)`.
   - Kiểm tra chống trùng mức snapshot: nếu `last_updated == task.last_updated`, trả về `UNCHANGED_RETRY = 5s` mà không gửi lại.
   - Nếu `task.raw_only` hoặc `task.collect_raw`: gọi `capture_raw()` đẩy `RawEnvelope` tới `raw.http_response`.
   - Gọi `normalize(feed, system_id)` $\rightarrow$ bọc `envelope_cls.build(feed, m)` $\rightarrow$ `sink.send(...)`.
   - Nếu chuẩn hóa lỗi (`ValueError`, `KeyError`): đóng gói `DlqEnvelope.build(...)`, gọi `sink.send_to_dlq([dlq])`, cập nhật `task.last_updated = last_updated` để không spam DLQ cho cùng 1 snapshot lỗi.
   - Nếu lỗi mạng/HTTP (`RequestException`): backoff lũy thừa `min(MAX_BACKOFF=300, 5 * 2 ** failures)`. Sau `failures >= 3`, xóa `task.url = None` để vòng sau tự `discover()` lại URL mới.
6. **`run_weather_task()`**:
   - Gọi `fetch_json()` tới Open-Meteo. Nếu bật `--raw`, gọi `capture_raw()`.
   - Gọi `parse_weather_response()` $\rightarrow$ `WeatherEnvelope.build()` $\rightarrow$ `sink.send()`. Nếu lỗi parse (`ValueError`, `KeyError`) thì đẩy `DlqEnvelope` vào DLQ và chờ `WEATHER_INTERVAL`. Nếu lỗi mạng thì backoff lũy thừa.

### 2.3. Sinks trong `ingestion/polling.py`
- **`JsonlSink`**: Ghi nối thêm vào `<out_dir>/<topic>.<system_id>.jsonl`, bảo vệ đồng thời bằng `threading.Lock()`.
- **`KafkaSink`**: Dùng `confluent_kafka.Producer({"bootstrap.servers": bootstrap, "linger.ms": 50, "compression.type": "lz4"})`. Mỗi bản ghi gọi `produce(topic, key=r.key(), value=r.model_dump_json())` + `poll(0)`, cuối lô gọi `flush(10)`.

### 2.4. Bộ phát lại dữ liệu Raw (`ingestion/replay.py`)
- `read_jsonl(path, systems)`: đọc từng dòng, bỏ qua dòng lỗi JSON, lọc theo `system_id`.
- `replay(paths, systems, start, end, speed, max_gap)`: sử dụng thuật toán **k-way merge với Min-Heap (`heapq`)** để trộn nhiều file JSONL theo trường `fetched_at` tăng dần theo thời gian mà không phải nạp toàn bộ file vào RAM. Hỗ trợ mô phỏng tốc độ (`speed=1` thời gian thực, `speed=0` nhanh nhất, `max_gap` giới hạn thời gian sleep).
- **Lưu ý thực tế**: Trong hàm `main()` của `ingestion/replay.py` (dòng 200-207), phần đọc `--raw-dir` bằng `glob` hiện bị comment lại và thay bằng đường dẫn hardcode `Path('/home/pthi35/code/Hust/2026_1/Pig Data/btl_bigdata/data/raw/raw.http_response.lyft_nyc.jsonl')`. Ngoài ra, hàm `from_raw_to_kafka(sink, envelope)` trong `ingestion/polling.py` (dòng 541) hiện là `pass`.

---

## 3. Nhánh Mô Phỏng Dữ Liệu (`gbfs_simulator/`)

### 3.1. Kiến trúc và các module của Simulator
`gbfs_simulator/` phục vụ kiểm thử tải lớn (load testing) và các kịch bản bất thường mà API thật hiếm gặp hoặc khó tái hiện:

| Module | Class / Hàm chính | Cơ chế hoạt động |
| :--- | :--- | :--- |
| `simulator/stations.py` | `Stations`, `build_stations()`, `information_message()`, `status_message()` | Sinh mảng NumPy cho 2.000 trạm phân bố theo 3 vùng (`residential` 50%, `office` 30%, `center` 20%) quanh tâm NYC `(40.710335, -73.99308)`, lệch pha `next_report` ngẫu nhiên trong `[0, ttl]`. |
| `simulator/demand.py` | `DemandModel`, `intensity()` | **Non-homogeneous Poisson Process**: $\lambda(h) = \text{base} + \sum \text{amp} \cdot \exp\left(-\frac{(h - \mu)^2}{2\sigma^2}\right)$. Khu dân cư sáng thuê nhiều / chiều trả nhiều; khu văn phòng ngược lại. |
| `simulator/weather.py` | `Weather`, `observe()`, `demand_factor()` | Chuỗi **Markov 4 trạng thái** (`dry`, `light`, `moderate`, `heavy`) cập nhật mỗi 15 phút mô phỏng, kết hợp hồi quy nhiệt độ theo giờ và hệ số suy giảm nhu cầu thuê/trả xe khi mưa/tuyết/gió mạnh. |
| `simulator/vehicles.py` | `Fleet`, `step()`, `due()`, `message()` | Mô phỏng 150 xe e-bike tự do (free-floating): khi đang chạy không phát tin; khi kết thúc chuyến thì trừ `current_range_meters`, kiểm tra pin yếu (`< 3000m`) hoặc hỏng ngẫu nhiên (1%), phát tin trạng thái khi đậu. |
| `simulator/scenarios.py` | `Storm`, `Truck`, `Outage`, `ScenarioManager` | Kích hoạt thủ công qua CLI/stdin hoặc tự động (`prob_per_sim_hour` / `schedule_hours`):<br>• `Storm`: đóng 8% trạm (`is_renting=is_returning=false`), ép weather `heavy`.<br>• `Truck`: tìm tối đa 4 trạm đầy (`>= 85%`) lấy xe và đổ vào tối đa 4 trạm vơi (`<= 15%`), gây bước nhảy đột biến.<br>• `Outage`: ngắt 5% trạm 5-15 phút, đệm tin vào buffer cục bộ; khi khôi phục thì nhân bản 20% (`duplicate_prob`), xáo trộn thứ tự (`shuffle=true`) và xả vào `engine.backlog` để kiểm thử deduplication & out-of-order handling. |
| `simulator/token_bucket.py` | `TokenBucket` | Giới hạn tốc độ phát tin (`capacity=500`, `refill_per_sec=200`). Tin backlog từ `Outage` được ưu tiên lấy token trước tin trực tiếp. |
| `simulator/schema.py` | `SchemaRegistry` | Nạp 5 JSON Schema Draft 2020-12 trong `gbfs_simulator/schemas/*.v1.json` (`additionalProperties: false`). |
| `simulator/publisher.py` | `Publisher`, `corrupt()`, `to_dlq()` | Gắn metadata (`schema_version`, `system_id`, `source="sim"`, `ingested_at`), cố tình làm hỏng theo tỉ lệ `inject_invalid_rate` (`missing` / `type` / `range`), validate qua `SchemaRegistry`; sai schema thì chuyển sang topic DLQ. |
| `simulator/sinks.py` | `_EnvelopeSink`, `DryRunSink`, `KafkaSink` | Bọc message từ `Publisher` vào `RawEnvelope` (dữ liệu hợp lệ) hoặc `DlqEnvelope` (dữ liệu lỗi) từ `common.envelope` trước khi gửi vào Kafka với `enable.idempotence=True` và xử lý `BufferError`. |

### 3.2. `gbfs_simulator/gbfs_prototype.py` & `gbfs_client.py`
Là một prototype gọn nhẹ poll một URL `gbfs.json` đơn lẻ (mặc định Citi Bike NYC), chuẩn hóa `station_information`, `station_status`, `free_bike_status`/`vehicle_status` (hỗ trợ v1.x/v2.x/v3.0) qua `GbfsPoller`, so khớp chuỗi JSON (`self.seen`) để bỏ qua bản ghi không đổi và đẩy qua cùng `Publisher` (với `source="gbfs"`).

---

## 4. Biểu đồ Luồng Thực Thi (Mermaid)

### 4.1. Luồng xử lý của `ingestion/polling.py`
```mermaid
flowchart TD
    START([main]) --> ARGS[Parse CLI: --sink, --raw, --raw-only, --once]
    ARGS --> TASKS[Tạo FeedTask & WeatherTask]
    TASKS --> POOL[ThreadPoolExecutor max_workers=8]
    POOL --> SCHED{Kiểm tra next_due <= now}
    SCHED -->|FeedTask| FT[run_feed_task]
    SCHED -->|WeatherTask| WT[run_weather_task]

    FT --> URL{Có URL?}
    URL -->|Chưa| DISC[discover gbfs.json]
    DISC -->|Thiếu feed| SKIP[Chờ 3600s]
    URL -->|Có| FETCH[fetch_json + sha256]
    FETCH -->|RequestException| BACKOFF[Exponential Backoff max 300s<br/>failures >= 3: reset URL]
    FETCH -->|OK| UNCH{last_updated trùng?}
    UNCH -->|Có| RETRY[Chờ UNCHANGED_RETRY 5s]
    UNCH -->|Không| RAW_CHK{--raw hoặc raw_only?}
    RAW_CHK -->|Có| CAP[capture_raw -> raw.http_response]
    RAW_CHK -->|raw_only| RET_TTL[Trả về interval / inf]
    RAW_CHK -->|Chuẩn hóa| NORM[normalize_status / normalize_information]
    NORM -->|ValueError/KeyError| DLQ[DlqEnvelope -> ingestion.dlq]
    NORM -->|OK| ENV[StationStatusEnvelope / StationInfoEnvelope]
    ENV --> SINK[KafkaSink / JsonlSink]
    SINK --> RET_TTL

    WT --> W_FETCH[fetch_json Open-Meteo]
    W_FETCH -->|OK + --raw| W_CAP[capture_raw -> raw.http_response]
    W_FETCH -->|OK| W_NORM[parse_weather_response -> WeatherEnvelope]
    W_NORM -->|ValueError/KeyError| W_DLQ[DlqEnvelope -> ingestion.dlq]
    W_NORM -->|OK| W_SINK[KafkaSink / JsonlSink]
```

### 4.2. Luồng mô phỏng trong `gbfs_simulator/simulator/engine.py`
```mermaid
sequenceDiagram
    participant Main as main.py
    participant Eng as Engine
    participant Scn as ScenarioManager
    participant Wth as Weather (Markov)
    participant TB as TokenBucket
    participant Pub as Publisher + SchemaRegistry
    participant Sink as KafkaSink (_EnvelopeSink)
    participant Kafka as Apache Kafka

    Main->>Eng: publish_information()
    Eng->>Pub: send("station_info", key, info)
    Pub->>Sink: _wrap() -> RawEnvelope
    Sink->>Kafka: produce(gbfs.station_information)

    loop Mỗi tick (0.25s thật = 15s mô phỏng)
        Main->>Eng: tick(dt_sim)
        Eng->>Scn: tick() [Storm / Truck / Outage]
        Eng->>Wth: observe() mỗi 15p mô phỏng
        Wth->>Pub: send("weather", lat_lon, obs)
        Eng->>Eng: _dynamics() (Poisson rents/returns)
        Eng->>Eng: _pump()
        Note over Eng,TB: 1. Offline stations -> Outage.buffer<br/>2. Outage backlog -> TokenBucket<br/>3. Online stations -> TokenBucket<br/>4. Free-floating Fleet -> TokenBucket
        Eng->>TB: try_acquire()
        TB-->>Eng: True
        Eng->>Pub: send("station_status", key, msg)
        Pub->>Pub: corrupt() nếu inject_rate > 0
        Pub->>Pub: SchemaRegistry.validate()
        alt Hợp lệ
            Pub->>Sink: send(topic, key, msg)
            Sink->>Sink: _wrap() -> RawEnvelope
            Sink->>Kafka: produce(gbfs.station_status)
        else Sai Schema
            Pub->>Sink: to_dlq() -> DlqEnvelope
            Sink->>Kafka: produce(ingestion.dlq)
        end
    end
```

---

## 5. Điểm lưu ý quan trọng khi bảo vệ đồ án
- **Sự khác biệt cấu trúc Envelope giữa hai nhánh**:
  - `ingestion/polling.py` đẩy bản ghi đã chuẩn hóa bọc trong `StationStatusEnvelope` (`record_type="station_status"`, `payload` là `StationStatus`), `StationInfoEnvelope`, `WeatherEnvelope`. Chỉ khi bật `--raw` hoặc với `free_bike_status` mới phát sinh `RawEnvelope` (`record_type="raw_response"`).
  - Ngược lại, `gbfs_simulator/simulator/sinks.py` (`_EnvelopeSink._wrap()`) bọc **tất cả** dữ liệu hợp lệ của simulator vào `RawEnvelope` (`record_type="raw_response"`, `source_kind="sim"`). Do đó, **Speed Layer (`speed/lib/transforms.py`) hiện chỉ parse `StationStatusEnvelope`, `StationInfoEnvelope`, `WeatherEnvelope` (`record_type` là `station_status`/`station.status`, v.v.) chứ không parse `RawEnvelope` (`raw_response`)**. Nếu muốn Speed Layer tiêu thụ dữ liệu trực tiếp từ Simulator, cần đồng bộ định dạng envelope ở `_EnvelopeSink` hoặc thêm bước giải nén `RawEnvelope`.
