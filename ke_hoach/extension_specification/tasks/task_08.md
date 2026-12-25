### Task ID and Name
**EXT-08 (`BAT-T5`) — Cập nhật `bronze_to_silver.py` (`vehicle_status`, nullable docks) và `silver_to_gold.py` (`station_hourly` mở rộng)**

### Objective
Hoàn thiện luồng Bronze → Silver → Gold để làm sạch dữ liệu `vehicle_status` (xe tự do), xử lý `station_status` có `num_docks_available = NULL` (trạm ảo), bổ sung cột `operator`, `h3_cell`, `is_virtual`, `avg_low_battery_count`, `avg_low_battery_ratio`, `empty_cell_flag` vào Gold `station_hourly`, và thêm cờ bỏ qua `station_profile_24h` (`--skip-profile`) theo kế hoạch cắt giảm đợt mở rộng.

### Prerequisites
- `EXT-04` đã hoàn thành (`vehicle_status` có trong `TOPIC_TO_DATASET`).
- `EXT-06` đã hoàn thành (định dạng `StationStatusEnvelope` / `StationInfoEnvelope` của trạm ảo đã chốt).

### Files to Modify
- `batch/storage.py`
- `batch/bronze_to_silver.py`
- `batch/data_quality.py`
- `batch/silver_to_gold.py`
- `batch/tests/test_silver_to_gold.py`

### Files to Create
- Không tạo file mới.

### Implementation Steps
1. Sửa `batch/storage.py` — hàm `parse_silver_row_fast(dataset: str, raw_envelope: str)`:
   - Import `get_operator` từ `common.virtual_station`.
   - Trong nhánh `dataset == "station_status"`:
     - Đọc `is_virtual = bool(p.get("is_virtual", False))`.
     - `lr = _parse_utc_dt(p.get("last_reported"), allow_none=True)`. Nếu `lr is None`:
       - Nếu `is_virtual`: fallback `lr = _parse_utc_dt(p["snapshot_ts"])`.
       - Nếu trạm thật: giữ nguyên `raise ValueError("missing_last_reported")`.
     - Đổi `num_docks_available` từ `_require_nonneg_int(...)` sang `_optional_nonneg_int(p.get("num_docks_available"), "num_docks_available")`.
     - Thêm vào dict trả về:
       - `"operator": str(p.get("operator") or get_operator(str(p["system_id"])))`
       - `"h3_cell": None if p.get("h3_cell") is None else str(p.get("h3_cell"))`
       - `"is_virtual": is_virtual`
       - `"low_battery_count": _optional_nonneg_int(p.get("low_battery_count"), "low_battery_count")`
       - `"low_battery_ratio": None if p.get("low_battery_ratio") is None else float(p["low_battery_ratio"])`
   - Trong nhánh `dataset == "station_information"`:
     - Thêm `"operator"`, `"h3_cell"`, `"is_virtual"` tương tự.
   - Thêm nhánh mới `dataset == "vehicle_status"`:
     - Yêu cầu `record_type == "free_bike_status"`.
     - `vid = p.get("vehicle_id") or p.get("bike_id")`; nếu `None` → `raise ValueError("missing_vehicle_id")`.
     - `snap = _parse_utc_dt(p["snapshot_ts"])`.
     - `lr = _parse_utc_dt(p.get("last_reported"), allow_none=True) or snap`.
     - `feed_lu = _parse_utc_dt(p.get("feed_last_updated"), allow_none=True) or snap`.
     - `ingest_ts = _parse_utc_dt(p["ingest_ts"])`.
     - Trả dict gồm: `system_id`, `operator`, `vehicle_id`, `vehicle_type`, `vehicle_type_id`, `lat` (float hoặc None), `lon` (float hoặc None), `is_disabled` (bool), `is_reserved` (bool), `current_range_meters` (float hoặc None), `feed_last_updated`, `last_reported`, `snapshot_ts`, `ingest_ts`, `source_version`, `fetched_at`, `event_date=snap.strftime("%Y-%m-%d")`.
     - *(Không lưu `rental_uris`.)*
2. Sửa `batch/bronze_to_silver.py`:
   - Trong `DEDUP_KEYS`: thêm `"vehicle_status": (["system_id", "vehicle_id", "snapshot_ts"], "ingest_ts")`.
   - *(Lưu ý: sau bước này, `vehicle_status` đã có trong `DEDUP_KEYS` nên `bronze_to_silver.py --dataset all` tự động xử lý cả 4 dataset.)*
3. Sửa `batch/data_quality.py`:
   - Trong `_dedup_key_from_row`: thêm nhánh `vehicle_status`:
     `return (sys.intern(row["system_id"]), sys.intern(row["vehicle_id"]), int(row["snapshot_ts"].timestamp()))`
   - Trong `_evaluate_status`: **không** đánh `FAIL` nếu `vehicle_status` chưa có dữ liệu của ngày cũ (chỉ thêm warning nếu `bronze_rows == 0` cho `vehicle_status`).
4. Sửa `batch/silver_to_gold.py`:
   - Import `get_operator` từ `common.virtual_station`.
   - Thêm vào cuối `HOURLY_COLUMNS`:
     ```python
     "operator",
     "h3_cell",
     "is_virtual",
     "avg_low_battery_count",
     "avg_low_battery_ratio",
     "empty_cell_flag",
     ```
   - Trong `compute_station_hourly(status_df, info_df)`:
     - Đảm bảo tương thích DataFrame cũ thiếu cột mới:
       - `df["is_virtual"] = df["is_virtual"].fillna(False).astype(bool)` nếu có, ngược lại `False`.
       - `df["operator"] = df["operator"].fillna(df["system_id"].map(get_operator))` nếu có, ngược lại `df["system_id"].map(get_operator)`.
       - `df["h3_cell"] = df["h3_cell"]` nếu có, ngược lại `None`.
       - `df["low_battery_count"] = pd.to_numeric(df["low_battery_count"], errors="coerce").fillna(0.0)` nếu có, ngược lại `0.0`.
       - `df["low_battery_ratio"] = pd.to_numeric(df["low_battery_ratio"], errors="coerce").fillna(0.0)` nếu có, ngược lại `0.0`.
     - **Sửa xử lý `num_docks_available` nullable**:
       - `docks = pd.to_numeric(df["num_docks_available"], errors="coerce").astype("float64")` (không `fillna(0)` trước khi xét `zero_dock_minutes`!).
       - `df["zero_dock_minutes"] = obs_minutes.where(is_installed & (~df["is_virtual"]) & docks.notna() & (docks == 0), 0.0)`.
       - Khi tính `reported_total`: dùng `docks.fillna(0)`.
       - Khi tính `eff_cap` và `occupancy_rate`: với `df["is_virtual"] == True`, giữ `capacity = NaN` và `occupancy_rate = NaN` (trạm ảo không có capacity cố định).
     - Khi `agg`:
       - `operator=("operator", "last")`
       - `h3_cell=("h3_cell", "last")`
       - `is_virtual=("is_virtual", "max")`
       - `avg_low_battery_count=("low_battery_count", "mean")`
       - `avg_low_battery_ratio=("low_battery_ratio", "mean")`
     - Sau `agg`: `agg["empty_cell_flag"] = (agg["min_bikes_available"] == 0).astype("int64")`.
     - Cast tường minh: `agg["is_virtual"] = agg["is_virtual"].astype(bool)` và `agg["h3_cell"] = agg["h3_cell"].where(agg["h3_cell"].notna(), None).astype(object)`.
   - Trong `run_silver_to_gold`: thêm tham số `skip_profile: bool = False`. Nếu `skip_profile=True` thì bỏ qua khối tái tổng hợp `station_profile_24h` và trả `profile_stations_written: 0`.
   - Trong `main()`: thêm CLI flag `--skip-profile` (`action="store_true"`).
5. Cập nhật `batch/tests/test_silver_to_gold.py`:
   - Thêm test `test_virtual_station_nullable_docks_and_low_battery`:
     - Trạm ảo `veo-nyc:882a100d63fffff` với `num_docks_available=None`, `is_virtual=True`, `low_battery_count=3`, `low_battery_ratio=0.25`, có 1 observation `bikes=0`.
     - Kiểm tra `zero_dock_minutes == 0.0`, `avg_docks_available` là `NaN`, `avg_low_battery_count` đúng, `empty_cell_flag == 1`, `operator == "veo"`, `is_virtual == True`.
     - Kiểm tra `run_silver_to_gold(..., skip_profile=True)` không tạo `gold/station_profile_24h/data.parquet`.

### Interface Contracts
- Silver dataset mới: `silver/vehicle_status/date=YYYY-MM-DD/data.parquet`.
- Gold `station_hourly`: giữ nguyên toàn bộ 18 cột cũ + thêm 6 cột mới (`operator`, `h3_cell`, `is_virtual`, `avg_low_battery_count`, `avg_low_battery_ratio`, `empty_cell_flag`).

### Expected Results
- `bronze_to_silver.py --dataset all` chạy sạch trên cả 4 dataset (`station_status`, `station_information`, `weather`, `vehicle_status`).
- `silver_to_gold.py --skip-profile` tạo `gold/station_hourly` bao gồm cả trạm thật và trạm ảo mà không cần tạo `station_profile_24h`.

### Acceptance Criteria
- [ ] `parse_silver_row_fast("station_status", ...)` chấp nhận `num_docks_available=None`.
- [ ] `parse_silver_row_fast("vehicle_status", ...)` chạy đúng và không giữ `rental_uris`.
- [ ] Trạm ảo có `zero_dock_minutes == 0.0` và `occupancy_rate` là `NaN` (không chia cho 0 / không bị `1.0` giả).
- [ ] `silver_to_gold.py --skip-profile` chạy idempotent và bỏ qua `station_profile_24h`.
- [ ] Toàn bộ `batch/tests/` pass 100%.

### Testing Requirements
```bash
./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v
```

### Potential Risks
- Khi `df.groupby(...).agg(h3_cell=("h3_cell", "last"))` gặp trộn `None` và chuỗi, pandas trả đúng `None`/`NaN`; kiểm tra kiểu PyArrow không lỗi `ArrowTypeError` khi cả partition chỉ có `None` (có thể cast `agg["h3_cell"] = agg["h3_cell"].where(agg["h3_cell"].notna(), None).astype(object)`).
- Test cũ `test_bat_t7.py` chạy `_run_day_dag` với dữ liệu synthetic không có `vehicle_status` — nhờ guard ở `data_quality.py` và default cột ở `silver_to_gold.py`, test cũ sẽ tiếp tục pass.

### Completion Checklist
- [ ] Đã sửa `batch/storage.py`, `bronze_to_silver.py`, `data_quality.py`, `silver_to_gold.py`.
- [ ] Đã thêm unit test trạm ảo & `--skip-profile` vào `batch/tests/test_silver_to_gold.py`.
- [ ] Toàn bộ `batch/tests/` pass.
