### Task ID and Name
**EXT-07 (`SPD-E2`) — Cập nhật Job A nhận trạm ảo, giữ `num_docks_available=NULL`, chỉnh cảnh báo và thêm chỉ số pin yếu**

### Objective
Cập nhật Speed Layer Job A (`speed/lib/*`, `speed/config.yaml`) để tiêu thụ trạm ảo từ `station.status` và `station.info`, bảo toàn `num_docks_available = None`, không kích hoạt cảnh báo `FULL` cho trạm ảo, chỉ ghi `alerts_log` đối với ô trạm ảo thường có ≥ 10 xe, và ghi đầy đủ `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` xuống ClickHouse.

### Prerequisites
- `EXT-01` đã hoàn thành (`StationStatus`, `StationInfo`, `common/virtual_station.py`).
- `EXT-05` đã hoàn thành (ClickHouse DDL đã có cột mở rộng & `num_docks_available Nullable(UInt16)`).
- `EXT-06` đã hoàn thành (`VirtualStationAggregator` xuất đúng schema trạm ảo).

### Files to Modify
- `speed/config.yaml`
- `speed/lib/config.py`
- `speed/lib/models.py`
- `speed/lib/transforms.py`
- `speed/lib/processor.py`
- `speed/lib/rules.py`
- `speed/lib/clickhouse_sink.py`

### Files to Create
- `speed/tests/test_job_a_virtual.py`

### Implementation Steps
1. Sửa `speed/config.yaml` & `speed/lib/config.py`:
   - Trong `AlertsConfig` (và mục `alerts:` của `config.yaml`), thêm:
     - `virtual_min_typical_bikes: int = 10`
     - `low_battery_range_meters: float = 5000.0`
   - Cập nhật `load_config()` đọc hai trường mới này với giá trị mặc định.
2. Sửa `speed/lib/transforms.py`:
   - `parse_station_status_envelope`: bổ sung select 5 cột từ `env.payload`:
     `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`.
   - `parse_station_info_envelope`: bổ sung select 3 cột từ `env.payload`:
     `operator`, `h3_cell`, `is_virtual`.
3. Sửa `speed/lib/models.py`:
   - `StationState`:
     - Đổi `prev_docks: Optional[int] = 0` (trong `from_dict`: giữ `None` nếu giá trị là `None`, không ép `int(None)`).
     - Thêm `is_virtual: bool = False`, `operator: Optional[str] = None`, `h3_cell: Optional[str] = None`, `recent_bikes: list[int] = field(default_factory=list)` (serialize/deserialize an toàn trong `from_dict`).
   - `StationStatusRtRecord`:
     - Đổi `num_docks_available: Optional[int]`.
     - Thêm `operator: Optional[str] = None`, `h3_cell: Optional[str] = None`, `is_virtual: int = 0`, `low_battery_count: Optional[int] = None`, `low_battery_ratio: Optional[float] = None`.
   - `StationInfoRecord`:
     - Thêm `operator: Optional[str] = None`, `h3_cell: Optional[str] = None`, `is_virtual: int = 0`.
   - `_clone_state`: nhớ copy `recent_bikes=list(state.recent_bikes)`.
4. Sửa `speed/lib/processor.py`:
   - Trong `process_station_info_batch`: truyền `operator`, `h3_cell`, `is_virtual` vào `StationInfoRecord`.
   - Trong `_normalize_status_rows`:
     - Đọc `is_virtual = bool(row.get("is_virtual", False))` (fallback `is_virtual_station_id(station_id, system_id)`).
     - Nếu `is_virtual` và `row.get("num_docks_available") is None`: đặt `docks = None`, `docks_ok = True` (**KHÔNG** ép về `0`).
     - Với trạm thật (`not is_virtual`): giữ nguyên `_safe_opt_nonneg_int(row.get("num_docks_available"), default=0)`.
   - Trong `_process_status_batch_unlocked`:
     - Cập nhật `state.is_virtual = is_virtual`, `state.operator`, `state.h3_cell`.
     - Nếu `is_virtual`: append `bikes` vào `state.recent_bikes` (giữ tối đa 60 phần tử cuối).
     - Tính `curr_cap`:
       `curr_cap = (bikes + disabled) if is_virtual else (bikes + disabled + (docks or 0) + docks_disabled)`
     - Truyền `operator`, `h3_cell`, `is_virtual=1 if is_virtual else 0`, `low_battery_count`, `low_battery_ratio` vào `StationStatusRtRecord`.
     - Truyền `is_virtual=is_virtual` vào `_evaluate_station_alerts(...)`.
     - Trong watchdog (`scan_silent_stations`): bỏ qua trạm ảo có `len(st.recent_bikes) < 3` hoặc `median(st.recent_bikes) < alerts_cfg.virtual_min_typical_bikes` (tránh báo `DISCONNECTED` giả cho ô trống bình thường!).
5. Sửa `speed/lib/rules.py`:
   - Trong `_compute_delta_record`: dùng `prev_docks_val = state.prev_docks or 0` và `docks_val = docks or 0` để không gặp `TypeError` khi `docks is None`.
   - Trong `_evaluate_station_alerts`, thêm tham số `is_virtual: bool = False`, đổi `docks: Optional[int]`:
     - Sửa guard:
       ```python
       if not is_installed or (not is_virtual and curr_cap == 0):
           state.empty_streak = 0
           state.full_streak = 0
           return emitted
       ```
     - **Rule `FULL`**: chỉ tăng `state.full_streak` khi `(not is_virtual) and (docks is not None) and is_returning and docks <= alerts_cfg.full_threshold`; ngược lại reset `state.full_streak = 0`.
     - **Rule `LOW_BATTERY`**: với trạm ảo (`is_virtual`), **không** trigger `ebike_depleted` hay alert `LOW_BATTERY` vào `alerts_log` (theo ADR-006; chỉ hiển thị bản đồ pin yếu qua cột `low_battery_count`/`low_battery_ratio`).
     - **Ngưỡng ô trạm ảo ghi `alerts_log`**: nếu `is_virtual`, tính `typical_bikes = statistics.median(state.recent_bikes)` khi `len(state.recent_bikes) >= 3`; nếu chưa đủ 3 mẫu hoặc `typical_bikes < alerts_cfg.virtual_min_typical_bikes` thì return `[]` (không emit `alerts_log`, vẫn giữ cập nhật streak).
     - Trong `_make_alert_record` / `build_telegram_html`: truyền `docks if docks is not None else 0` hoặc hiển thị `"N/A"` nếu `docks is None` (an toàn không `TypeError`).
6. Sửa `speed/lib/clickhouse_sink.py`:
   - Thêm `"operator"`, `"h3_cell"`, `"is_virtual"`, `"low_battery_count"`, `"low_battery_ratio"` vào `STATION_STATUS_COLUMNS`.
   - Thêm `"operator"`, `"h3_cell"`, `"is_virtual"` vào `DIM_STATION_COLUMNS`.
   - Trong `_status_rows`:
     - Đổi `_uint16(r.num_docks_available)` → `_opt_uint16(r.num_docks_available)`.
     - Append `r.operator or ""`, `r.h3_cell`, `_uint8_bool(r.is_virtual)`, `_opt_uint16(r.low_battery_count)`, `float(r.low_battery_ratio) if r.low_battery_ratio is not None else None`.
   - Trong `_station_info_rows`: append `r.operator or ""`, `r.h3_cell`, `_uint8_bool(r.is_virtual)`.
   - Chú ý `_insert_rows` đã tự bỏ qua cột chưa tồn tại qua `DESCRIBE TABLE`, nên tương thích ngược an toàn!
7. Tạo `speed/tests/test_job_a_virtual.py` kiểm thử:
   - Trạm ảo `num_docks_available=None` → giữ nguyên `None` ở `StationStatusRtRecord` và `ClickHouseSink._status_rows`.
   - Trạm ảo không bao giờ phát alert `FULL`.
   - Trạm ảo baseline median = 5 xe về 0 liên tục 3 chu kỳ → **0** alert trong `alerts_log`.
   - Trạm ảo baseline median = 12 xe về 0 liên tục 3 chu kỳ → **có** alert `EMPTY`.
   - Trạm ảo có `low_battery_count=3`, `low_battery_ratio=0.25` → truyền đúng xuống `_status_rows`, không spam `LOW_BATTERY` alert.
   - Trạm thật `lyft_nyc` giữ nguyên 100% hành vi cũ.

### Interface Contracts
- `StatefulStationProcessor.process_status_batch` giữ nguyên signature; trả `StatusBatchResult` với `StationStatusRtRecord` có thêm `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` và `num_docks_available: Optional[int]`.
- `ClickHouseSink` ghi đúng thứ tự cột `STATION_STATUS_COLUMNS` và `DIM_STATION_COLUMNS`.

### Expected Results
- Khi chạy Job A với luồng hỗn hợp Citi Bike + Veo, `bigdata.station_latest` và `bigdata.station_status_rt` có đầy đủ cả trạm thật và trạm ảo, với trạm ảo có `num_docks_available IS NULL` và `is_virtual = 1`.
- Không có bất kỳ alert `FULL` nào cho `veo-nyc` / `veo-nyq` / `lime_new_york`.

### Acceptance Criteria
- [ ] `num_docks_available` của trạm ảo luôn là `None`/`NULL` từ đầu vào tới ClickHouse.
- [ ] Không phát cảnh báo `FULL` cho trạm ảo.
- [ ] Chỉ ghi `alerts_log` cho trạm ảo có `median(recent_bikes) >= 10` (sau ≥ 3 mẫu).
- [ ] `low_battery_count` và `low_battery_ratio` được ghi đúng vào `station_latest` và `station_status_rt`.
- [ ] Không có lỗi `TypeError` khi `docks=None` ở delta filter, alert rules, hoặc watchdog.
- [ ] `speed/tests/test_job_a_virtual.py` và `speed/tests/test_virtual_station_aggregator.py` pass 100%.

### Testing Requirements
```bash
./venv/bin/python -m pytest speed/tests/ -q
```

### Potential Risks
- `speed/lib/processor.py` có 2-phase commit (`commit=False` rồi `commit_status_batch`) — nếu quên copy `recent_bikes` trong `_clone_state`, list sẽ bị share giữa state staged và state committed.
- Nhớ kiểm tra `speed/lib/clickhouse_sink.py` khi `station_latest` dùng chung `STATION_STATUS_COLUMNS` với `station_status_rt` — đã khớp nếu `EXT-05` thêm đủ 5 cột cho **cả hai** bảng.
- `build_spark_session` trong `speed/lib/spark_utils.py` không cần đổi vì `STATION_STATUS_ENVELOPE_SCHEMA` tự sinh từ Pydantic `StationStatusEnvelope`!

### Completion Checklist
- [ ] Đã sửa `speed/config.yaml`, `config.py`, `models.py`, `transforms.py`, `processor.py`, `rules.py`, `clickhouse_sink.py`.
- [ ] Đã tạo và pass `speed/tests/test_job_a_virtual.py`.
- [ ] Đã xác minh tương thích ngược với trạm thật `lyft_nyc`.
