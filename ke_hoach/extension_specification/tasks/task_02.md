### Task ID and Name
**EXT-02 (`ING-E1`) — Cập nhật poller đa nguồn (`max(ttl, 60)`, loại `bird-new-york`, tra `vehicle_types`, cờ bật/tắt Lime)**

### Objective
Cập nhật `ingestion/const.py` và `ingestion/polling.py` để chỉ poll đúng các nguồn trong phạm vi mở rộng (`lyft_nyc`, `veo-nyc`, `veo-nyq`, tùy chọn `lime_new_york`), loại `bird-new-york`, đảm bảo chu kỳ poll GBFS tối thiểu là `60` giây (tránh gọi Veo mỗi 5s vì `ttl=0`), tra cứu `vehicle_types` để phân biệt scooter vs e-bike, và tránh poll `station_information` của Lime khi bật Lime.

### Prerequisites
- `EXT-01` đã hoàn thành (`common/virtual_station.py` và `normalize_free_bike` nhận `vehicle_type_map`).

### Files to Modify
- `ingestion/const.py`
- `ingestion/polling.py`
- `ingestion/tests/test_polling.py`

### Files to Create
- Không tạo file mới.

### Implementation Steps
1. Sửa `ingestion/const.py`:
   - Bổ sung trường `"feeds"` cho từng hệ thống:
     - `lyft_nyc`: `"feeds": ("station_status", "station_information")`
     - `veo-nyc`: `"feeds": ("free_bike_status",)`
     - `veo-nyq`: `"feeds": ("free_bike_status",)`
     - `lime_new_york`: `"feeds": ("free_bike_status",)`
   - Loại `bird-new-york` khỏi danh sách mặc định (có thể comment lại kèm chú thích: `# Loại 22/12/2026: còn 1 xe, mốc dừng 04/12, station_status rỗng`).
   - Thêm hàm `get_enabled_systems() -> list[dict]`:
     - Đọc env `ENABLED_SYSTEMS` (CSV, mặc định `lyft_nyc,veo-nyc,veo-nyq`).
     - Đọc env `ENABLE_LIME` (mặc định `false`); nếu `true` thì bổ sung `lime_new_york` nếu chưa có.
     - Trả về danh sách dict trong `SYSTEMS` khớp `system_id`.
2. Sửa `ingestion/polling.py`:
   - Import `MIN_GBFS_POLL_INTERVAL_S` từ `common.virtual_station` và `get_enabled_systems` từ `ingestion.const`.
   - Thêm hằng `MIN_GBFS_POLL_INTERVAL = int(os.getenv("MIN_GBFS_POLL_INTERVAL", str(MIN_GBFS_POLL_INTERVAL_S)))` (giữ `MIN_INTERVAL = 5` cho exponential backoff khi lỗi mạng/429).
   - Trong `run_feed_task`: sửa tính `interval` từ `max(MIN_INTERVAL, ...)` thành:
     ```python
     ttl = feed.get("ttl")
     interval = max(
         MIN_GBFS_POLL_INTERVAL,
         ttl if isinstance(ttl, (int, float)) else DEFAULT_TTL,
     )
     ```
   - Thêm cache thread-safe `VEHICLE_TYPE_MAPS: dict[str, dict[str, str]] = {}` và `_VEHICLE_TYPE_LOCK = threading.Lock()`.
   - Viết helper `discover_vehicle_types(session, system_id: str, feeds: dict[str, str]) -> None`:
     - Nếu `"vehicle_types"` có trong `feeds`: gọi `get_json(session, feeds["vehicle_types"])`.
     - Duyệt `body.get("data", {}).get("vehicle_types", [])`, xây dict `{str(vt["vehicle_type_id"]): str(vt.get("form_factor") or "unknown")}`.
     - Lưu vào `VEHICLE_TYPE_MAPS[system_id]` dưới lock.
     - Mọi lỗi HTTP/JSON chỉ log `WARNING`, không ném exception làm fail `discover()`.
   - Gọi `discover_vehicle_types(...)` bên trong `discover()`.
   - Khi gọi `normalize(feed, system_id)` trong `run_feed_task`: nếu `task.feed_name == "free_bike_status"`, truyền `vehicle_type_map=VEHICLE_TYPE_MAPS.get(system_id)`.
   - Trong `main()`: dùng `get_enabled_systems()` và với mỗi system chỉ tạo `FeedTask` cho `s.get("feeds", FEED_NAMES)` (không tạo `station_information`/`station_status` task cho Veo/Lime).
   - Kiểm tra đoạn `if COVERAGE_TRACKER is not None:` trong `run_feed_task`: **không** gọi `COVERAGE_TRACKER.update_status` với `free_bike_status` (vì `FreeBikeStatus` có `station_id=None`); tạm guard `elif task.feed_name == "station_status":` (việc ghi vehicle coverage chi tiết làm ở `EXT-03`).
3. Cập nhật `ingestion/tests/test_polling.py`:
   - Thêm test `test_get_enabled_systems_excludes_bird_and_toggles_lime`.
   - Thêm test `test_run_feed_task_enforces_min_60s_for_ttl_zero`.
   - Thêm test `test_run_feed_task_free_bike_uses_vehicle_types_map_and_drops_rental_uris`.
   - Cập nhật assertion của test `test_run_feed_task_end_to_end_and_dlq` sang `wait == 60` và `wait_bad == 60` để khớp yêu cầu mới `max(ttl, 60)` (ghi rõ comment `# EXT-02: enforce max(ttl, 60)`).

### Interface Contracts
- `ingestion.const.get_enabled_systems() -> list[dict]`: trả list dict gồm `url`, `version`, `system_id`, `feeds`.
- `ingestion.polling.VEHICLE_TYPE_MAPS`: `dict[str, dict[str, str]]` map `system_id -> {vehicle_type_id -> form_factor}`.

### Expected Results
- Khi chạy `./venv/bin/python -m ingestion.polling --sink file --out-dir /tmp/test_ext02 --once`:
  - Chỉ poll `lyft_nyc` (`station_status`, `station_information`), `veo-nyc` (`free_bike_status`), `veo-nyq` (`free_bike_status`), và `weather/nyc`.
  - Không poll `bird-new-york` và không poll `lime_new_york` (khi `ENABLE_LIME` chưa bật).
  - Các dòng JSONL `vehicle.status.veo-*.jsonl` có `operator="veo"`, `vehicle_id`, `vehicle_type`, `feed_last_updated`, `last_reported != null`, và **không** có `rental_uris`.

### Acceptance Criteria
- [ ] `bird-new-york` không nằm trong `get_enabled_systems()` mặc định.
- [ ] Khi `ENABLE_LIME=true`, `lime_new_york` được thêm và chỉ poll `free_bike_status`.
- [ ] Feed trả `ttl=0` được lên lịch lại sau **≥ 60 giây** (không phải 5 giây).
- [ ] `vehicle_types` được tải khi `discover()` và áp dụng vào `normalize_free_bike()`; khi `vehicle_types` lỗi/thiếu, poller vẫn chạy bình thường.
- [ ] `COVERAGE_TRACKER` không còn nhận list `[None, None, ...]` từ `free_bike_status`.
- [ ] Unit test pass 100%.

### Testing Requirements
```bash
./venv/bin/python -m pytest ingestion/tests/test_polling.py ingestion/tests/test_virtual_station_common.py -q
```
(Nếu máy có internet và user cho phép test live: chạy `--once` với `--sink file --out-dir /tmp/gbfs_check` và kiểm tra số bản ghi `veo-nyc`, `veo-nyq`, `lyft_nyc`.)

### Potential Risks
- `test_run_feed_task_end_to_end_and_dlq` cũ trong `ingestion/tests/test_polling.py` assert `wait == 15` và `wait_bad == 10` — do `ttl` mẫu < 60, sau khi áp `max(ttl, 60)` hai assertion đó sẽ trả `60`. Cần cập nhật chúng rõ ràng.
- Không bật `--raw` cho Veo nếu chưa giải quyết Q2 (liên quan `rental_uris` trong raw response).

### Completion Checklist
- [ ] Đã cập nhật `ingestion/const.py`.
- [ ] Đã cập nhật `ingestion/polling.py`.
- [ ] Đã cập nhật và pass `ingestion/tests/test_polling.py`.
- [ ] Đã kiểm tra không có `rental_uris` trong output chuẩn hóa `vehicle.status`.
