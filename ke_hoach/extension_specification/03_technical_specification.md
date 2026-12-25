# 03 — Đặc tả kỹ thuật chi tiết

Tài liệu này khóa toàn bộ hợp đồng interface, schema dữ liệu, cấu hình và pseudocode để agent triển khai thực hiện **không cần thiết kế lại**.

---

## 1. Hằng số & tiện ích dùng chung — `common/virtual_station.py` (FILE MỚI)

```python
H3_RESOLUTION: int = 8
DEPOT_LAT: float = 40.9056
DEPOT_LON: float = -73.8346
DEPOT_EXCLUDE_RADIUS_M: float = 100.0
LOW_BATTERY_RANGE_M: float = 5000.0       # < 5 km coi là pin yếu
VIRTUAL_ALERT_MIN_TYPICAL_BIKES: int = 10 # ô trạm ảo chỉ ghi alerts_log khi baseline >= 10 xe
LIME_BRONX_LAT_SPLIT: float = 40.79       # >= 40.79 -> Bronx, < 40.79 -> Queens
MIN_GBFS_POLL_INTERVAL_S: int = 60        # max(ttl, 60)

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

DEFAULT_ENABLED_SYSTEMS: tuple[str, ...] = ("lyft_nyc", "veo-nyc", "veo-nyq")
```

### Interface functions
| Hàm | Chữ ký & Trả về | Hành vi & Edge cases |
| :--- | :--- | :--- |
| `get_operator(system_id: str) -> str` | `str -> str` | Trả `SYSTEM_OPERATOR.get(system_id, system_id)`. |
| `make_virtual_station_id(system_id: str, h3_cell: str) -> str` | `f"{system_id}:{h3_cell}"` | Luôn dùng dấu `:`, khớp quy tắc PDF. |
| `is_virtual_station_id(station_id: str, system_id: Optional[str] = None) -> bool` | `bool` | `True` nếu `station_id` bắt đầu bằng `f"{system_id}:"` hoặc chứa `:` với hậu tố dài 15 ký tự hex (H3 index). |
| `haversine_m(lat1, lon1, lat2, lon2) -> float` | 4 `float` → `float` (mét) | Dùng `R = 6371000.0`. |
| `is_in_depot(lat: float, lon: float) -> bool` | `bool` | `True` nếu `haversine_m(lat, lon, DEPOT_LAT, DEPOT_LON) <= DEPOT_EXCLUDE_RADIUS_M`. |
| `is_vehicle_available(is_disabled: bool, is_reserved: bool, current_range_meters: Optional[float]) -> bool` | `bool` | `(not is_disabled) and (not is_reserved) and (current_range_meters is None or current_range_meters > 0)`. Chú ý: `0` hoặc âm → `False`; `None` → `True` (chỉ kiểm tra nếu feed có trường này). |
| `is_low_battery_range(current_range_meters: Optional[float]) -> bool` | `bool` | `current_range_meters is not None and 0 < current_range_meters < LOW_BATTERY_RANGE_M`. |
| `resolve_virtual_station_district(system_id: str, lat: float) -> str` | `str` | Nếu `system_id in VEO_SYSTEM_DISTRICT` trả ngay (`"Bronx"` / `"Queens"`). Nếu `system_id == "lime_new_york"` trả `"Bronx" if lat >= LIME_BRONX_LAT_SPLIT else "Queens"`. Ngược lại trả `"Không rõ"`. |

---

## 2. Schema Pydantic & Kafka Envelope

### 2.1 `common/schemas/free_bike_status.py` (SỬA)

Cập nhật class `FreeBikeStatus`:
- **Giữ tương thích ngược** với các field cũ (`bike_id`, `snapshot_ts`, `last_reported`, `lat`, `lon`, `is_reserved`, `is_disabled`, `vehicle_type_id`, `current_range_meters`, `station_id`, `pricing_plan_id`, `extra`, `source_version`, `ingest_ts`).
- **Thêm trường mới** (tất cả có default để dữ liệu JSONL cũ vẫn parse được):
  - `operator: str = ""` (trong `normalize_free_bike`: gán `get_operator(system_id)`).
  - `vehicle_id: Optional[str] = None` (nếu thiếu thì tự gán `= bike_id` trong `@model_validator(mode="after")`; nếu đầu vào GBFS 3.0 chỉ có `vehicle_id` thì gán `bike_id = vehicle_id`).
  - `vehicle_type: str = "unknown"` (tra cứu từ `vehicle_type_map: Optional[dict[str, str]] = None`, fallback `b.get("vehicle_type")`, cuối cùng `"unknown"`).
  - `feed_last_updated: Optional[datetime] = None` (trong `normalize_free_bike`: gán `to_dt(feed.get("last_updated"))`).
- **Loại bỏ `rental_uris`**:
  ```python
  EXCLUDED_EXTRA_KEYS = {"rental_uris"}
  extra={k: v for k, v in b.items() if k not in CORE and k not in EXCLUDED_EXTRA_KEYS}
  ```
- **Chữ ký `normalize_free_bike`**:
  ```python
  def normalize_free_bike(
      feed: dict,
      system_id: str,
      vehicle_type_map: Optional[dict[str, str]] = None,
  ) -> list[FreeBikeStatus]:
  ```
  - Hỗ trợ cả `feed["data"]["bikes"]` (GBFS 2.x) lẫn `feed["data"]["vehicles"]` (GBFS 3.0).
  - Dùng `b.get("bike_id") or b.get("vehicle_id")`; nếu cả hai `None` → bỏ qua bản ghi và tăng `skipped`.
  - Gán `last_reported = to_dt(b.get("last_reported")) or to_dt(feed.get("last_updated"))` để khớp quy tắc FR-09 (Veo luôn thiếu `last_reported`).

#### Ví dụ message Kafka `vehicle.status` (Veo Bronx)
- **Key**: `veo-nyc:c524c9ab-9c66-5bbb-b733-f11e731a2279`
- **Value**:
```json
{
  "schema_version": "1.0",
  "record_type": "free_bike_status",
  "system_id": "veo-nyc",
  "source_version": "2.2",
  "source_last_updated": "2026-12-22T13:00:00Z",
  "source_ttl": 0,
  "fetched_at": "2026-12-22T13:00:02.123456Z",
  "payload": {
    "system_id": "veo-nyc",
    "operator": "veo",
    "bike_id": "c524c9ab-9c66-5bbb-b733-f11e731a2279",
    "vehicle_id": "c524c9ab-9c66-5bbb-b733-f11e731a2279",
    "vehicle_type": "scooter",
    "vehicle_type_id": "3",
    "snapshot_ts": "2026-12-22T13:00:00Z",
    "feed_last_updated": "2026-12-22T13:00:00Z",
    "last_reported": "2026-12-22T13:00:00Z",
    "lat": 40.888293,
    "lon": -73.841991,
    "is_reserved": false,
    "is_disabled": false,
    "current_range_meters": 44167.0,
    "station_id": null,
    "pricing_plan_id": "151",
    "extra": {},
    "source_version": "2.2",
    "ingest_ts": "2026-12-22T13:00:02.123456Z"
  }
}
```
*(Chú ý: không còn `rental_uris` trong `extra`.)*

### 2.2 `common/envelope.py` (SỬA) — 2 BUG BẮT BUỘC PHẢI FIX

1. Trong `FreeBikeStatusEnvelope`, **override `key()`**:
   ```python
   class FreeBikeStatusEnvelope(GbfsEnvelope):
       topic: ClassVar[str] = "vehicle.status"
       record_type: Literal["free_bike_status"] = "free_bike_status"
       payload: FreeBikeStatus

       def key(self) -> str:
           vid = self.payload.vehicle_id or self.payload.bike_id
           return f"{self.system_id}:{vid}"
   ```
2. Trong `AnyEnvelope`, **thêm `FreeBikeStatusEnvelope`**:
   ```python
   AnyEnvelope = Annotated[
       Union[StationStatusEnvelope, StationInfoEnvelope, FreeBikeStatusEnvelope,
             WeatherEnvelope, DlqEnvelope, RawEnvelope],
       Field(discriminator="record_type"),
   ]
   ```

### 2.3 `common/schemas/station_status.py` (SỬA)

Thay đổi trên `StationStatus`:
- `num_docks_available: Optional[int] = Field(default=0, ge=0)` *(đổi từ `int` sang `Optional[int]`; trong `normalize_status`, giữ `s.get("num_docks_available", 0)` cho trạm thật để trạm thật không bị đổi hành vi; trạm ảo truyền tường minh `None`)*
- Thêm trường mới (default tương thích ngược với dữ liệu `lyft_nyc` cũ):
  - `operator: Optional[str] = None` (trong `normalize_status`: `get_operator(system_id)`)
  - `h3_cell: Optional[str] = None`
  - `is_virtual: bool = False`
  - `low_battery_count: Optional[int] = Field(default=None, ge=0)`
  - `low_battery_ratio: Optional[float] = Field(default=None, ge=0.0, le=1.0)`

#### Ví dụ message Kafka `station.status` (Trạm ảo Veo Bronx)
- **Key**: `veo-nyc:882a100d63fffff`
- **Value**:
```json
{
  "schema_version": "1.0",
  "record_type": "station_status",
  "system_id": "veo-nyc",
  "source_version": "2.2",
  "source_last_updated": "2026-12-22T13:00:00Z",
  "source_ttl": 60,
  "fetched_at": "2026-12-22T13:00:07.500000Z",
  "payload": {
    "system_id": "veo-nyc",
    "operator": "veo",
    "station_id": "veo-nyc:882a100d63fffff",
    "h3_cell": "882a100d63fffff",
    "is_virtual": true,
    "snapshot_ts": "2026-12-22T13:00:00Z",
    "last_reported": "2026-12-22T13:00:00Z",
    "num_bikes_available": 14,
    "num_bikes_disabled": 1,
    "num_docks_available": null,
    "num_docks_disabled": 0,
    "num_ebikes_available": 2,
    "low_battery_count": 3,
    "low_battery_ratio": 0.2143,
    "is_installed": true,
    "is_renting": true,
    "is_returning": false,
    "vehicle_types_available": [
      {"vehicle_type_id": "scooter", "count": 12},
      {"vehicle_type_id": "electric_bike", "count": 2}
    ],
    "extra": {"district": "Bronx", "h3_resolution": 8},
    "source_version": "2.2",
    "ingest_ts": "2026-12-22T13:00:07.500000Z"
  }
}
```
*(Ghi chú: `num_docks_available: null`, `is_returning: false` hoặc `true` đều an toàn vì Job A sẽ kiểm tra `docks is not None` trước khi xét `FULL`.)*

### 2.4 `common/schemas/station_info.py` (SỬA)

Thêm trường mới (default tương thích ngược):
- `operator: Optional[str] = None` (trong `normalize_information`: `get_operator(system_id)`)
- `h3_cell: Optional[str] = None`
- `is_virtual: bool = False`

---

## 3. Đặc tả Ingestion (`ingestion/const.py`, `ingestion/polling.py`, `ingestion/monitoring.py`)

### 3.1 `ingestion/const.py`
- Thêm cờ `enabled: bool` (hoặc hàm `get_enabled_systems()` đọc env `ENABLED_SYSTEMS` và `ENABLE_LIME`):
  - `lyft_nyc`: `enabled = True`
  - `veo-nyc`: `enabled = True`
  - `veo-nyq`: `enabled = True`
  - `lime_new_york`: `enabled = (os.getenv("ENABLE_LIME", "false").lower() == "true")`
  - `bird-new-york`: **loại bỏ** (hoặc `enabled = False`, chú thích rõ lý do: còn 1 xe, dừng 4/12, `station_status` rỗng).

### 3.2 `ingestion/polling.py`
1. Thêm hằng `MIN_GBFS_POLL_INTERVAL = MIN_GBFS_POLL_INTERVAL_S` (`60`).
   - Trong `run_feed_task`:
     ```python
     ttl = feed.get("ttl")
     interval = max(
         MIN_GBFS_POLL_INTERVAL,
         ttl if isinstance(ttl, (int, float)) else DEFAULT_TTL,
     )
     ```
   - Giữ `MIN_INTERVAL = 5` cho tính backoff lỗi mạng/429.
2. **Tra cứu `vehicle_types`**:
   - Thêm cache `VEHICLE_TYPE_MAPS: dict[str, dict[str, str]] = {}` (thread-safe bằng `threading.Lock`).
   - Trong `discover()`: nếu `feeds.get("vehicle_types")` tồn tại, gọi `get_json()` lấy map `{str(vt["vehicle_type_id"]): str(vt.get("form_factor") or "unknown")}` và lưu vào `VEHICLE_TYPE_MAPS[system_id]`.
   - Nếu `vehicle_types` không tồn tại hoặc lỗi HTTP → log WARNING, để map rỗng `{}` (không làm fail task).
   - Khi gọi `normalize_free_bike` trong `run_feed_task`: truyền `vehicle_type_map=VEHICLE_TYPE_MAPS.get(system_id)`.
3. **Sửa `COVERAGE_TRACKER`**:
   - Chỉ gọi `COVERAGE_TRACKER.update_status(...)` khi `task.feed_name == "station_status"`.
   - Với `task.feed_name == "free_bike_status"`: gọi `COVERAGE_TRACKER.update_vehicles(system_id, count=len(normalized), feed_last_updated=last_updated, ingest_ts=...)` (thêm hàm trong `monitoring.py`).
4. **Cảnh báo**: Với `system_id` dạng dockless (`veo-nyc`, `veo-nyq`, `lime_new_york`), `station_status` / `station_information` có thể không tồn tại → `discover()` tiếp tục trả `MISSING_FEED_RECHECK = 3600` như hiện tại. Lưu ý riêng với **Lime**: `static_data/station.info.lime_new_york.jsonl` cho thấy Lime CÓ `station_information` (virtual stations) — khi `ENABLE_LIME=true`, có thể thêm tùy chọn CLI `--feeds` hoặc giữ `FEEDS` để Lime chỉ poll `free_bike_status` (không trộn trạm ảo gốc của Lime với trạm ảo H3 của nhóm!). **BẮT BUỘC** hỗ trợ trường `feeds` tùy chọn trên từng entry trong `SYSTEMS` để:
   - `lyft_nyc`: `feeds = ("station_status", "station_information")`
   - `veo-nyc`: `feeds = ("free_bike_status",)`
   - `veo-nyq`: `feeds = ("free_bike_status",)`
   - `lime_new_york`: `feeds = ("free_bike_status",)`

### 3.3 `ingestion/monitoring.py`
- Mở rộng `StationCoverageTracker` (hoặc thêm `SourceHealthTracker`) ghi nhận cho từng `system_id`:
  - `feed_type`: `"station"` hoặc `"vehicle"`
  - `last_count`: số trạm/xe ở snapshot gần nhất
  - `last_updated`: mốc `last_updated` của feed
  - `avg_latency_s`: trung bình `(fetched_at - feed_last_updated)`
  - `snapshots_seen`, `error_count`, `rate_limit_count`
- Giữ nguyên toàn bộ signature/keys cũ trong `SystemCoverage.to_dict()` để các test trong `ingestion/tests/test_polling.py` tiếp tục pass.
- Thêm CLI `python -m ingestion.monitoring --export out/source_coverage.json` (tùy chọn xuất JSON) và log định kỳ trong `polling.py` khi có cờ `--coverage-report`.

---

## 4. Đặc tả Virtual Station Aggregator (MỚI)

Files:
- `speed/lib/virtual_station.py` (logic thuần + state + anomaly guard, dễ unit test không cần Kafka)
- `speed/jobs/virtual_station_aggregator.py` (CLI + vòng lặp Kafka consumer/producer)

### 4.1 Pseudocode xử lý snapshot trong `VirtualStationAggregator`

```python
class SystemSnapshotBuffer:
    feed_ts: str                  # ISO UTC của snapshot_ts / feed_last_updated
    first_received_mono: float    # time.monotonic() lúc nhận xe đầu tiên
    last_received_mono: float     # time.monotonic() lúc nhận xe gần nhất
    vehicles: dict[str, dict]     # dedup theo vehicle_id trong cùng snapshot

class VirtualStationAggregator:
    # State bền vững (lưu JSON atomic .tmp -> os.replace + .bak):
    # - prev_active_cells: dict[str, set[str]]          # system_id -> tập h3_cell đang active (>0) hoặc đã thấy
    # - emitted_info_cells: dict[str, set[str]]         # system_id -> tập h3_cell đã gửi station.info
    # - recent_valid_counts: dict[str, list[int]]       # tối đa 20 snapshot gần nhất mỗi system_id
    # - last_processed_feed_ts: dict[str, str]          # chống xử lý lùi/trùng snapshot

    def ingest_vehicle_envelope(self, env_dict: dict, now_mono: float) -> None:
        # 1. Parse/validate FreeBikeStatusEnvelope (record_type == "free_bike_status")
        # 2. Bỏ qua nếu thiếu lat hoặc lon
        # 3. feed_ts = p.feed_last_updated or p.snapshot_ts
        # 4. Nếu last_processed_feed_ts[sys] đã có và feed_ts <= last_processed_feed_ts[sys]: bỏ qua (stale/dup)
        # 5. Đưa vào buffer[sys][feed_ts].vehicles[vid] = p (giữ bản mới hơn)

    def flush_ready(self, now_mono: float, quiet_s: float = 5.0, max_wait_s: float = 20.0, force: bool = False):
        # Với từng (sys, feed_ts) trong buffer:
        #   nếu force HOẶC (now_mono - last_received_mono >= quiet_s) HOẶC (now_mono - first_received_mono >= max_wait_s):
        #     gọi process_snapshot(sys, feed_ts, list(buf.vehicles.values()))

    def process_snapshot(self, system_id: str, feed_ts: datetime, vehicles: list[dict]):
        # 1. Lọc kho: kept = [v for v in vehicles if not is_in_depot(v.lat, v.lon)]
        # 2. Anomaly guard:
        #    history = recent_valid_counts[system_id]
        #    total_raw = len(kept)
        #    nếu total_raw == 0: -> ABORT (bỏ cả chu kỳ, log WARNING)
        #    nếu len(history) >= 3:
        #        med = statistics.median(history)
        #        nếu med > 0 và total_raw < min_count_ratio * med:  # mặc định 0.5
        #            -> ABORT (bỏ cả chu kỳ, log WARNING)
        # 3. Khởi tạo buckets = defaultdict(CellStats)
        #    Với mỗi v trong kept:
        #      h3_cell = h3.latlng_to_cell(v.lat, v.lon, H3_RESOLUTION)
        #      nếu v.is_disabled:
        #          buckets[h3_cell].disabled += 1
        #          continue
        #      nếu not is_vehicle_available(v.is_disabled, v.is_reserved, v.current_range_meters):
        #          continue
        #      b = buckets[h3_cell]
        #      b.available += 1
        #      b.vtypes[v.vehicle_type] += 1
        #      nếu v.vehicle_type in ("ebike", "electric_bike", "bicycle"):
        #          b.ebikes += 1
        #      nếu is_low_battery_range(v.current_range_meters):
        #          b.low_battery += 1
        # 4. Tạo StationStatusEnvelope cho:
        #    - mọi cell in buckets có available > 0
        #    - mọi cell in prev_active_cells[system_id] nhưng không có available > 0 -> phát bản ghi 0 xe!
        #      (num_bikes_available=0, low_battery_count=0, low_battery_ratio=0.0, num_docks_available=None)
        # 5. Với mỗi cell chưa có trong emitted_info_cells[system_id]:
        #    - lat_c, lon_c = h3.cell_to_latlng(cell)
        #    - district = resolve_virtual_station_district(system_id, lat_c)
        #    - tạo StationInfoEnvelope (capacity=None, operator=..., h3_cell=cell, is_virtual=True, name=f"[{district}] {op.title()} {cell}")
        # 6. Cập nhật prev_active_cells[system_id] = {c for c, b in buckets.items() if b.available > 0}
        #    (giữ hoặc xóa? Giữ các ô vừa phát 0 xe trong active? KHÔNG: phát 0 một lần rồi bỏ khỏi prev_active_cells
        #     để không spam bản ghi 0 mãi mỗi phút; nếu xe quay lại thì ô sẽ lại vào prev_active_cells!)
        # 7. Cập nhật recent_valid_counts[system_id] (append total_raw, giữ tối đa 20)
        # 8. Cập nhật last_processed_feed_ts[system_id] = feed_ts
```

> **Lưu ý edge case quan trọng về `prev_active_cells`**:
> - Ô A có 5 xe ở `t=1` → phát `bikes=5`, `prev_active_cells` chứa `A`.
> - Ô A không còn xe khả dụng ở `t=2` → phát `bikes=0`, xóa `A` khỏi `prev_active_cells` (tránh spam `bikes=0` vô hạn khi ô trống kéo dài), nhưng giữ `A` trong `emitted_info_cells` để không gửi lại `station.info`.
> - Ô A chỉ có 1 xe đang `is_disabled=True` ở `t=2` → `available=0`, `disabled=1` → vẫn phát `bikes=0, num_bikes_disabled=1`.
> - `low_battery_ratio = round(low_battery / available, 4) if available > 0 else 0.0`.

### 4.2 Cấu hình CLI `speed/jobs/virtual_station_aggregator.py`
```bash
python -m speed.jobs.virtual_station_aggregator \
  --kafka kafka:29092 \
  --input-topic vehicle.status \
  --status-topic station.status \
  --info-topic station.info \
  --group-id gbfs-virtual-station-aggregator \
  --state /checkpoints/virtual_station_state.json \
  --quiet-seconds 5.0 \
  --max-wait-seconds 20.0 \
  --min-count-ratio 0.5
```
- Hỗ trợ `--jsonl-in` + `--jsonl-out-dir` (chế độ test offline không cần Kafka).
- Commit offset Kafka **chỉ sau khi** Producer `flush(10)` thành công và `save_state()` hoàn tất.

---

## 5. Đặc tả Speed Layer (Job A)

Các file cần sửa: `speed/config.yaml`, `speed/lib/config.py`, `speed/lib/models.py`, `speed/lib/transforms.py`, `speed/lib/processor.py`, `speed/lib/rules.py`, `speed/lib/clickhouse_sink.py`.

1. **`speed/config.yaml` & `speed/lib/config.py`**:
   ```yaml
   alerts:
     ...
     virtual_min_typical_bikes: 10
     low_battery_range_meters: 5000
   ```
2. **`speed/lib/transforms.py`**:
   - Trong `parse_station_status_envelope`: select thêm `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`.
   - Trong `parse_station_info_envelope`: select thêm `operator`, `h3_cell`, `is_virtual`.
3. **`speed/lib/models.py`**:
   - `StationState`: thêm `prev_docks: Optional[int] = 0`, `recent_bikes: list[int] = field(default_factory=list)` (tối đa 60 mẫu gần nhất để tính median baseline cho trạm ảo), `is_virtual: bool = False`, `operator: Optional[str] = None`, `h3_cell: Optional[str] = None`.
   - `StationStatusRtRecord`: đổi `num_docks_available: Optional[int]`, thêm `operator: Optional[str] = None`, `h3_cell: Optional[str] = None`, `is_virtual: int = 0`, `low_battery_count: Optional[int] = None`, `low_battery_ratio: Optional[float] = None`.
   - `StationInfoRecord`: thêm `operator: Optional[str] = None`, `h3_cell: Optional[str] = None`, `is_virtual: int = 0`.
4. **`speed/lib/processor.py`**:
   - Trong `_normalize_status_rows`:
     - Nếu `row.get("is_virtual")` là `True` (hoặc `num_docks_available is None` và `is_virtual`): **giữ `docks = None`**, KHÔNG ép thành `0`!
     - Với trạm thật (`not is_virtual`): giữ nguyên default `0` nếu thiếu.
   - Trong `_process_status_batch_unlocked`:
     - Cập nhật `state.recent_bikes.append(bikes)` (giữ tối đa 60 phần tử) khi `is_virtual`.
     - Tính `curr_cap`: với trạm ảo (`is_virtual`), đặt `curr_cap = bikes + disabled` (không cộng `None`); với trạm thật giữ nguyên `bikes + disabled + (docks or 0) + docks_disabled`.
     - **Quan trọng**: Trong `_evaluate_station_alerts`, điều kiện `if not is_installed or curr_cap == 0: return emitted` sẽ **bỏ qua** ô trạm ảo vừa về `0 xe` nếu dùng `curr_cap == 0`! Vì vậy sửa thành:
       ```python
       if not is_installed or (not is_virtual and curr_cap == 0):
           state.empty_streak = 0
           state.full_streak = 0
           return emitted
       ```
5. **`speed/lib/rules.py`**:
   - **Rule `FULL`**: chỉ đánh giá khi `docks is not None` AND `not is_virtual` AND `is_returning`.
   - **Rule `LOW_BATTERY`**: với trạm ảo, nếu `low_battery_count is not None and low_battery_count > 0` (hoặc `low_battery_ratio >= 0.3` — *xem câu hỏi mở Q3 ở `06_decisions_and_assumptions.md`*): có thể ghi `LOW_BATTERY`; mặc định **chỉ kích hoạt `LOW_BATTERY` khi có `battery_pct` / `ebike_depleted` như cũ cho Citi Bike, và với trạm ảo hiển thị pin yếu qua bản đồ pin yếu từ cột `low_battery_count`/`low_battery_ratio`** để tránh spam `alerts_log`.
   - **Ngưỡng ô trạm ảo ghi `alerts_log`**:
     - Nếu `is_virtual`: tính `typical_bikes = max(state.recent_bikes)` hoặc `median(state.recent_bikes)` — dùng **`statistics.median(state.recent_bikes)`** (khi `len(state.recent_bikes) >= 3`, trước đó chưa ghi). Nếu `typical_bikes < alerts_cfg.virtual_min_typical_bikes` (`10`) → **KHÔNG emit bất kỳ alert nào** cho ô trạm ảo đó (chỉ cập nhật streak).
   - **Delta `ΔBikes` cho trạm ảo**: `state.prev_docks` có thể `None` → trong `_compute_delta_record`, bảo vệ phép nhân `delta_cfg.rebalance_ratio * (state.prev_docks or 0)` và `curr_cap = bikes + disabled + (docks or 0) + docks_disabled`.
6. **`speed/lib/clickhouse_sink.py`**:
   - Đổi `_uint16(r.num_docks_available)` → `_opt_uint16(r.num_docks_available)`.
   - Thêm `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` vào `STATION_STATUS_COLUMNS`; thêm `operator`, `h3_cell`, `is_virtual` vào `DIM_STATION_COLUMNS`.
   - Vì `ClickHouseSink._insert_rows` **đã tự động đọc `DESCRIBE TABLE` và bỏ qua cột chưa tồn tại**, code mới tương thích ngược an toàn ngay cả trước khi migrate DDL!

---

## 6. Đặc tả Batch Layer

### 6.1 `batch/config.py` & `batch/kafka_to_bronze.py`
- `batch/config.py`:
  - Thêm `"vehicle.status": "vehicle_status"` vào `TOPIC_TO_DATASET`.
  - Thêm `BATCH_SKIP_ML_FEATURES = os.getenv("BATCH_SKIP_ML_FEATURES", "true").lower() == "true"` và `BATCH_SKIP_PROFILE_24H = os.getenv("BATCH_SKIP_PROFILE_24H", "false").lower() == "true"`.
- `batch/kafka_to_bronze.py`:
  - `RECORD_TYPE_TO_TOPIC`: thêm `"free_bike_status": "vehicle.status"`.
  - `SKIPPED_FILE_PREFIXES`: xóa `"vehicle.status."` → chỉ còn `("ingestion.dlq", "dlq.", "raw.http_response")`.
  - `_extract_record`: xóa `"free_bike_status"` khỏi điều kiện bỏ qua → chỉ còn `if record_type in ("dlq", "raw_response"): return None, {}`.
- **Cập nhật test cũ**: `batch/tests/test_batch_pipeline.py:258` (`test_new_topics_skip_raw_and_corrupt_bronze_parquet`) — đổi assertion để xác nhận `vehicle.status` **được nạp** vào dataset `vehicle_status` (thay vì bị bỏ qua).

### 6.2 `batch/storage.py` (`parse_silver_row_fast`)
- Với `dataset == "station_status"`:
  - `num_docks_available`: đổi sang `_optional_nonneg_int(p.get("num_docks_available"), "num_docks_available")`.
  - Thêm `operator` (`p.get("operator") or get_operator(system_id)`), `h3_cell` (`p.get("h3_cell")`), `is_virtual` (`bool(p.get("is_virtual", False))`), `low_battery_count` (`_optional_nonneg_int`), `low_battery_ratio` (`float` hoặc `None`).
  - `last_reported`: nếu `p.get("last_reported")` là `None` và `is_virtual` là `True`, fallback sang `snapshot_ts`; trạm thật thiếu `last_reported` vẫn quarantine `missing_last_reported` như cũ.
- Với `dataset == "vehicle_status"` (MỚI):
  - `record_type == "free_bike_status"`.
  - Extract: `system_id`, `operator`, `vehicle_id` (`p.get("vehicle_id") or p.get("bike_id")`), `vehicle_type` (`p.get("vehicle_type") or "unknown"`), `vehicle_type_id`, `lat`, `lon`, `is_disabled`, `is_reserved`, `current_range_meters`, `feed_last_updated`, `last_reported`, `snapshot_ts`, `ingest_ts`, `fetched_at`, `event_date`.
  - Bỏ `rental_uris` nếu dữ liệu cũ có chứa trong `extra`.
- Với `dataset == "station_information"`:
  - Thêm `operator`, `h3_cell`, `is_virtual`.

### 6.3 `batch/bronze_to_silver.py`
- `DEDUP_KEYS`: thêm `"vehicle_status": (["system_id", "vehicle_id", "snapshot_ts"], "ingest_ts")`.

### 6.4 `batch/silver_to_gold.py`
- Thêm vào `HOURLY_COLUMNS`:
  - `operator` (str), `h3_cell` (str/None), `is_virtual` (bool), `avg_low_battery_count` (float), `avg_low_battery_ratio` (float), `empty_cell_flag` (int: `1` nếu `min_bikes_available == 0` ngược lại `0`).
- Xử lý `num_docks_available` nullable:
  - Khi `is_virtual == True`: `avg_docks_available = NaN`, `zero_dock_minutes = 0.0`, `occupancy_rate = NaN` (vì `capacity` là `None`).
  - **Không** gọi `.fillna(0)` cho `num_docks_available` đối với trạm ảo khi tính `zero_dock_minutes`.
- Thêm tham số `skip_profile: bool = False` (CLI `--skip-profile`) để có thể bỏ qua `station_profile_24h` theo kế hoạch đợt mở rộng mà không phá test `test_silver_to_gold.py`.

### 6.5 `batch/gold_to_clickhouse.py` & `batch/dags/daily_batch_dag.py`
- `hourly_df_to_flow_batch_rows`: bổ sung map `operator`, `h3_cell`, `is_virtual` (`1`/`0`), `low_battery_count` (làm tròn `avg_low_battery_count` hoặc `0`), `low_battery_ratio` (`float` hoặc `0.0`).
- `daily_batch_dag.py`: thêm hỗ trợ env `BATCH_SKIP_ML_FEATURES` (bỏ qua task `forecast_features` khi bằng `true`) và `BATCH_SKIP_PROFILE_24H` (truyền `--skip-profile` vào `silver_to_gold`).

---

## 7. Đặc tả ClickHouse DDL & Migration (`serving/clickhouse/`)

### 7.1 Thay đổi trên `serving/clickhouse/init/`
*(Lưu ý quan trọng: `apply_ddl` trong `ch_writer.py` tách câu SQL bằng dấu `;`, nên **TUYỆT ĐỐI KHÔNG viết dấu `;` trong dòng comment SQL**!)*

- **`010_realtime.sql`**:
  - `dim_station`: thêm `operator LowCardinality(String) DEFAULT ''`, `h3_cell Nullable(String)`, `is_virtual UInt8 DEFAULT 0`.
  - `station_latest`: đổi `num_docks_available Nullable(UInt16) DEFAULT NULL`, thêm `operator LowCardinality(String) DEFAULT ''`, `h3_cell Nullable(String)`, `is_virtual UInt8 DEFAULT 0`, `low_battery_count Nullable(UInt16) DEFAULT NULL`, `low_battery_ratio Nullable(Float32) DEFAULT NULL`.
  - `station_status_rt`: đổi `num_docks_available Nullable(UInt16) DEFAULT NULL`, thêm 5 cột tương tự `station_latest`.
- **`020_batch.sql`**:
  - `station_flow_batch`: thêm `operator LowCardinality(String) DEFAULT ''`, `h3_cell Nullable(String)`, `is_virtual UInt8 DEFAULT 0`, `low_battery_count Float32 DEFAULT 0`, `low_battery_ratio Float32 DEFAULT 0`.
- **`040_serving.sql`**:
  - `v_dim_station`: select thêm `operator`, `h3_cell`, `is_virtual`.
  - `v_station_flow_hourly`: select thêm `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` (nhánh `batch` lấy từ `station_flow_batch`; nhánh `realtime` lấy `any(operator)`, `any(h3_cell)`, `max(is_virtual)` từ `station_flow_rt` hoặc join `v_dim_station` — **chốt join `v_dim_station` hoặc default từ `system_id` để `station_flow_rt` không phải đổi khóa/schema tối thiểu**; chi tiết ở `task_10.md`).

### 7.2 Script migration idempotent (cho volume ClickHouse đã có dữ liệu)
Tạo file mới `serving/clickhouse/migrations/001_multimodal_extension.sql`:
```sql
ALTER TABLE bigdata.dim_station
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0;

ALTER TABLE bigdata.station_latest
    MODIFY COLUMN num_docks_available Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_count Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS low_battery_ratio Nullable(Float32) DEFAULT NULL;

ALTER TABLE bigdata.station_status_rt
    MODIFY COLUMN num_docks_available Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_count Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS low_battery_ratio Nullable(Float32) DEFAULT NULL;

ALTER TABLE bigdata.station_flow_batch
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_count Float32 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_ratio Float32 DEFAULT 0;
```

### 7.3 `serving/boostrap/district.py` & `load_dim_station.py`
Trong `resolve_district(name, region_id, lat, lon, system_id=None)`:
- Tham số `system_id: Optional[str] = None` (mặc định `None` để giữ tương thích ngược với 100% test cũ!).
- Nếu `system_id in ("veo-nyc", "veo-nyq")`: trả `(VEO_SYSTEM_DISTRICT[system_id], "system_id")`.
- Nếu `system_id == "lime_new_york"` và `station_id` là trạm ảo (hoặc không có tiền tố `[Bronx]`/`[Queens]`): trả `("Bronx", "lime_lat")` nếu `lat >= 40.79` else `("Queens", "lime_lat")`.
- Ngược lại giữ nguyên thứ tự ưu tiên cũ (`name` → `region` → `coords`).

---

## 8. Đặc tả Grafana & Alerting

### 8.1 `serving/grafana/provisioning/alerting/rules.yaml`
- **Rule A** (`uid: fg5nyjk4udcsgc`): thêm `AND system_id = 'lyft_nyc'` vào `WHERE`.
- **Rule C** (`uid: bg5nz9da5oc1sf`): thêm `WHERE system_id = 'lyft_nyc'` trước `GROUP BY system_id`.
- **Rule B** (heartbeat pipeline) và **Rule D/E** (ML-09): giữ nguyên.

### 8.2 Dashboards mới (không phá dashboard cũ)
1. **`serving/grafana/dashboards/multimodal_map.json`** (MỚI — `SRV-E2`):
   - Biến template: `operator` (`citibike`, `veo`, `lime`), `district` (`Manhattan`, `Brooklyn`, `Queens`, `Bronx`, ...), `vehicle_type` (từ khóa `mapKeys(vehicle_types_available)`), `system_id`.
   - Panels:
     1. KPI cards: Tổng số xe Citi Bike, Tổng xe Veo Bronx, Tổng xe Veo Queens, Tổng xe pin yếu (< 5 km).
     2. **Bản đồ micromobility chung** (`geomap`): join `station_latest FINAL` với `v_dim_station`, lọc theo `operator`, `district`, `vehicle_type`.
     3. **Bản đồ pin yếu** (`geomap`): lọc `is_virtual = 1 AND low_battery_count > 0`, kích thước/màu theo `low_battery_count` và `low_battery_ratio`.
     4. Bảng top 20 ô H3 cần thay pin trước.
2. **`serving/grafana/dashboards/region_operator_comparison.json`** (MỚI — `SRV-E3`):
   - Panels **bắt buộc** (Veo Bronx vs Veo Queens):
     1. So sánh số xe khả dụng theo thời gian (`veo-nyc` vs `veo-nyq` từ `station_status_rt`).
     2. Mức biến động theo giờ (từ `v_station_flow_hourly`: `bikes_in`, `bikes_out`, `abs(net_flow)`).
     3. Số ô H3 trống theo giờ (`num_bikes_available = 0`).
   - Panels **có điều kiện** (khi Lime chạy được):
     4. Tỷ trọng xe Lime vs Veo trong cùng `h3_cell` (`GROUP BY h3_cell HAVING uniqExact(operator) >= 2`).
     5. Danh sách ô H3 mà cả Lime và Veo đều hết xe.
   - Panel **demo** (chỉ minh họa):
     6. Nhịp theo giờ (chuẩn hóa theo quy mô đội xe) + lớp thời tiết từ `weather_latest`.

---

## 9. Biến môi trường mới & phụ thuộc

### Biến môi trường
| Biến | Mặc định | Nơi dùng | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| `ENABLED_SYSTEMS` | `lyft_nyc,veo-nyc,veo-nyq` | `ingestion/const.py` | Danh sách `system_id` cần poll. |
| `ENABLE_LIME` | `false` | `ingestion/const.py` | Bật `lime_new_york` khi kiểm tra xong điều khoản & feed ổn định. |
| `MIN_GBFS_POLL_INTERVAL` | `60` | `ingestion/polling.py` | Chu kỳ poll tối thiểu (`max(ttl, 60)`). |
| `VSA_QUIET_SECONDS` | `5.0` | `virtual_station_aggregator.py` | Thời gian chờ im lặng để chốt snapshot H3. |
| `VSA_MAX_WAIT_SECONDS` | `20.0` | `virtual_station_aggregator.py` | Trần thời gian chờ tối đa 1 snapshot. |
| `VSA_MIN_COUNT_RATIO` | `0.5` | `virtual_station_aggregator.py` | Ngưỡng anomaly guard bỏ qua chu kỳ nếu số xe giảm > 50%. |
| `BATCH_SKIP_ML_FEATURES` | `true` | `daily_batch_dag.py` | Bỏ qua `forecast_features` trong đợt mở rộng. |
| `BATCH_SKIP_PROFILE_24H` | `false` | `daily_batch_dag.py` | Bỏ qua `station_profile_24h` nếu đặt `true`. |

### Phụ thuộc mới
- **`h3>=4.1,<5`** (dùng API H3 v4: `h3.latlng_to_cell(lat, lon, res)` và `h3.cell_to_latlng(cell)`): thêm vào `requirements.txt` và `speed/Dockerfile`. *(Lưu ý: `h3` KHÔNG dùng trong `batch/` hay `serving/` sau khi `h3_cell` được gắn ở Aggregator, nên không cần thêm vào `batch/requirements.txt` hay `serving/requirements.txt`.)*
