### Task ID and Name
**EXT-01 — Nền tảng `common/`: sửa `FreeBikeStatusEnvelope`, mở rộng schema và tạo `common/virtual_station.py`**

### Objective
Tạo module hằng số/hàm thuần dùng chung cho trạm ảo H3 và sửa hai bug nghiêm trọng trong `common/envelope.py` (`FreeBikeStatusEnvelope.key()` trả `:None` và thiếu khỏi `AnyEnvelope`), đồng thời mở rộng schema `FreeBikeStatus`, `StationStatus`, `StationInfo` theo đúng đặc tả đa nguồn GBFS mà vẫn giữ tương thích ngược 100%.

### Prerequisites
- Python environment `./venv/bin/python` hoạt động.
- Có thư viện `pydantic>=2.0`. Cài thêm `h3>=4.1,<5` vào `./venv` (dùng trong các task sau; `EXT-01` chỉ khai báo vào `requirements.txt` và `speed/Dockerfile`).

### Files to Modify
- `common/envelope.py`
- `common/schemas/free_bike_status.py`
- `common/schemas/station_status.py`
- `common/schemas/station_info.py`
- `requirements.txt`
- `speed/Dockerfile`

### Files to Create
- `common/virtual_station.py`
- `ingestion/tests/test_virtual_station_common.py`

### Implementation Steps
1. Tạo file `common/virtual_station.py` chứa đúng các hằng số và hàm thuần trong Mục 1 của `03_technical_specification.md`:
   - `H3_RESOLUTION = 8`
   - `DEPOT_LAT = 40.9056`, `DEPOT_LON = -73.8346`, `DEPOT_EXCLUDE_RADIUS_M = 100.0`
   - `LOW_BATTERY_RANGE_M = 5000.0`
   - `VIRTUAL_ALERT_MIN_TYPICAL_BIKES = 10`
   - `LIME_BRONX_LAT_SPLIT = 40.79`
   - `MIN_GBFS_POLL_INTERVAL_S = 60`
   - `SYSTEM_OPERATOR`, `VEO_SYSTEM_DISTRICT`, `DEFAULT_ENABLED_SYSTEMS`
   - Hàm `get_operator`, `make_virtual_station_id`, `is_virtual_station_id`, `haversine_m`, `is_in_depot`, `is_vehicle_available`, `is_low_battery_range`, `resolve_virtual_station_district`.
2. Sửa `common/schemas/free_bike_status.py`:
   - Thêm các field optional/default vào `FreeBikeStatus`:
     - `operator: str = ""`
     - `vehicle_id: Optional[str] = None`
     - `vehicle_type: str = "unknown"`
     - `feed_last_updated: Optional[datetime] = None`
   - Trong `validate_location_or_station`, đồng bộ `vehicle_id` ↔ `bike_id` (nếu `self.vehicle_id is None`, đặt `self.vehicle_id = self.bike_id`).
   - Thêm `EXCLUDED_EXTRA_KEYS = {"rental_uris"}` và loại bỏ các key này khi tạo `extra`.
   - Cập nhật chữ ký `normalize_free_bike(feed: dict, system_id: str, vehicle_type_map: Optional[dict[str, str]] = None) -> list[FreeBikeStatus]`:
     - Đọc danh sách xe từ `feed["data"].get("bikes")` nếu có, ngược lại `feed["data"].get("vehicles") or []`.
     - Lấy `vid = b.get("bike_id") or b.get("vehicle_id")`; nếu `vid is None` bỏ qua bản ghi (`skipped += 1`).
     - Gán `bike_id=str(vid)`, `vehicle_id=str(vid)`.
     - Gán `operator=get_operator(system_id)`.
     - Gán `feed_last_updated=to_dt(feed.get("last_updated"))`.
     - Gán `last_reported=to_dt(b.get("last_reported")) or feed_last_updated` (để Veo không bị `None`).
     - Xác định `vehicle_type`: tra `vehicle_type_map.get(str(vtid))` nếu có; nếu không thì `str(b["vehicle_type"])` nếu có; ngược lại `"unknown"`.
3. Sửa `common/envelope.py`:
   - Trong class `FreeBikeStatusEnvelope`, override method `key(self) -> str`:
     ```python
     def key(self) -> str:
         vid = self.payload.vehicle_id or self.payload.bike_id
         return f"{self.system_id}:{vid}"
     ```
   - Trong `AnyEnvelope = Annotated[Union[...], Field(discriminator="record_type")]`, thêm `FreeBikeStatusEnvelope` vào trong `Union[...]`.
4. Sửa `common/schemas/station_status.py`:
   - Đổi `num_docks_available: int = Field(default=0, ge=0)` thành `num_docks_available: Optional[int] = Field(default=0, ge=0)`.
   - Thêm 5 field có default tương thích ngược:
     - `operator: Optional[str] = None`
     - `h3_cell: Optional[str] = None`
     - `is_virtual: bool = False`
     - `low_battery_count: Optional[int] = Field(default=None, ge=0)`
     - `low_battery_ratio: Optional[float] = Field(default=None, ge=0.0, le=1.0)`
   - Trong `normalize_status`: truyền `operator=get_operator(system_id)` và giữ `num_docks_available=s.get("num_docks_available", 0)` cho trạm thật.
5. Sửa `common/schemas/station_info.py`:
   - Thêm 3 field có default: `operator: Optional[str] = None`, `h3_cell: Optional[str] = None`, `is_virtual: bool = False`.
   - Trong `normalize_information`: truyền `operator=get_operator(system_id)`.
6. Thêm dòng `h3>=4.1,<5` vào `requirements.txt` (giữ thứ tự alphabet nếu phù hợp). Kiểm tra `speed/Dockerfile` đã copy và cài `requirements.txt` nên tự động có `h3` khi rebuild (thêm comment hoặc kiểm tra lệnh `grep -vE` không lọc nhầm `h3`).
7. Tạo file test `ingestion/tests/test_virtual_station_common.py` kiểm tra toàn bộ hàm và schema ở trên (gồm round-trip `FreeBikeStatusEnvelope` qua `parse_envelope()` với dữ liệu mẫu chứa `rental_uris` và thiếu `last_reported`).

### Interface Contracts
- `common.virtual_station.*` là module thuần Python (không phụ thuộc `h3`, Kafka, ClickHouse).
- `FreeBikeStatusEnvelope.key()` trả `f"{system_id}:{vehicle_id}"`.
- `parse_envelope(json_str)` phải trả `FreeBikeStatusEnvelope` khi `record_type == "free_bike_status"`.
- `StationStatus` chấp nhận `num_docks_available=None` và `low_battery_ratio` trong `[0.0, 1.0]`.

### Expected Results
- Mọi envelope (`StationStatus`, `StationInfo`, `FreeBikeStatus`, `Weather`, `Dlq`, `Raw`) serialize/deserialize đúng qua `common.envelope.parse_envelope`.
- Không còn `rental_uris` trong `extra` của `FreeBikeStatus`.
- Dữ liệu JSONL cũ thiếu các field mới vẫn parse thành công.

### Acceptance Criteria
- [ ] `FreeBikeStatusEnvelope.key()` không bao giờ chứa `:None`.
- [ ] `parse_envelope(env.model_dump_json())` trả đúng `isinstance(..., FreeBikeStatusEnvelope)`.
- [ ] `normalize_free_bike` loại `rental_uris`, gán `last_reported = feed.last_updated` khi thiếu `b["last_reported"]`, tra cứu đúng `vehicle_type_map`.
- [ ] `StationStatus(..., num_docks_available=None, is_virtual=True)` hợp lệ.
- [ ] `is_in_depot(40.9056, -73.8346)` là `True`; điểm cách ~150 m là `False`.
- [ ] `is_vehicle_available` trả `False` khi `is_disabled=True`, `is_reserved=True`, hoặc `current_range_meters=0`; trả `True` khi `current_range_meters=None` và không disabled/reserved.
- [ ] `is_low_battery_range(4999)` là `True`, `is_low_battery_range(5000)` là `False`, `is_low_battery_range(0)` là `False`.
- [ ] Tất cả unit test cũ và mới đều pass.

### Testing Requirements
Chạy:
```bash
./venv/bin/python -m pytest ingestion/tests/test_virtual_station_common.py ingestion/tests/test_polling.py serving/tests/test_serving_units.py -q
./venv/bin/python -m unittest batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v
```
Edge cases bắt buộc:
- Feed GBFS 3.0 dùng `data.vehicles` và `vehicle_id` thay vì `data.bikes` và `bike_id`.
- `last_reported=0` hoặc `None` ở Veo.
- `current_range_meters=None`, `0`, `-1`, `4999.9`, `5000.0`.
- `parse_envelope()` trên JSON cũ trong `out/vehicle.status.veo-nyc.jsonl` (không có field `vehicle_id`, `operator`, `vehicle_type`).

### Potential Risks
- `requirements.txt` có rất nhiều package ghim version; chỉ thêm đúng 1 dòng `h3>=4.1,<5`, không nâng version package khác.
- Trong `FreeBikeStatus`, nếu khai báo `bike_id` là bắt buộc mà Pydantic validate trước validator cho GBFS 3.0 thì sẽ fail — dùng `@model_validator(mode="before")` để điền `bike_id` từ `vehicle_id` nếu thiếu.

### Completion Checklist
- [ ] Đã tạo `common/virtual_station.py`.
- [ ] Đã sửa `common/envelope.py` (`key()` + `AnyEnvelope`).
- [ ] Đã sửa `common/schemas/free_bike_status.py`, `station_status.py`, `station_info.py`.
- [ ] Đã thêm `h3>=4.1,<5` vào `requirements.txt` và xác nhận `speed/Dockerfile` cài nó.
- [ ] Đã tạo và pass `ingestion/tests/test_virtual_station_common.py`.
- [ ] Không có regression trên test cũ.
