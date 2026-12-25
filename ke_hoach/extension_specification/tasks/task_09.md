### Task ID and Name
**EXT-09 (`BAT-T6`) — Cập nhật `gold_to_clickhouse.py` và `daily_batch_dag.py` (nạp Batch View mở rộng, bỏ qua `forecast_features` theo env)**

### Objective
Cập nhật `batch/gold_to_clickhouse.py` để đẩy đầy đủ cột mở rộng (`operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`) vào `bigdata.station_flow_batch` và cập nhật `batch_watermark` riêng theo từng `system_id` (`lyft_nyc`, `veo-nyc`, `veo-nyq`, tùy chọn `lime_new_york`). Đồng thời cập nhật `batch/dags/daily_batch_dag.py` để có thể bỏ qua `forecast_features` và `station_profile_24h` trong đợt mở rộng theo PDF mục 6 & 8.

### Prerequisites
- `EXT-05` đã hoàn thành (ClickHouse `station_flow_batch` có 5 cột mới).
- `EXT-08` đã hoàn thành (Gold `station_hourly` có 6 cột mới).

### Files to Modify
- `batch/config.py`
- `batch/gold_to_clickhouse.py`
- `batch/dags/daily_batch_dag.py`
- `batch/tests/test_bat_t6.py`

### Files to Create
- Không tạo file mới.

### Implementation Steps
1. Sửa `batch/config.py`:
   - Thêm 2 biến cấu hình (mặc định an toàn cho đợt mở rộng):
     ```python
     BATCH_SKIP_ML_FEATURES = os.getenv("BATCH_SKIP_ML_FEATURES", "true").lower() == "true"
     BATCH_SKIP_PROFILE_24H = os.getenv("BATCH_SKIP_PROFILE_24H", "false").lower() == "true"
     ```
2. Sửa `batch/gold_to_clickhouse.py`:
   - Import `get_operator` từ `common.virtual_station`.
   - Trong `hourly_df_to_flow_batch_rows(hourly_df, computed_at)`:
     - Với mỗi dòng `r`, bổ sung 5 key mới (xử lý an toàn `None`/`NaN` bằng `pd.isna()`):
       ```python
       sys_id = str(r["system_id"])
       op_raw = r.get("operator")
       h3_raw = r.get("h3_cell")
       lb_cnt = r.get("avg_low_battery_count")
       lb_rat = r.get("avg_low_battery_ratio")
       ```
       - `"operator": get_operator(sys_id) if op_raw is None or pd.isna(op_raw) else str(op_raw)`
       - `"h3_cell": None if h3_raw is None or pd.isna(h3_raw) else str(h3_raw)`
       - `"is_virtual": 0 if r.get("is_virtual") is None or pd.isna(r.get("is_virtual")) else (1 if bool(r.get("is_virtual")) else 0)`
       - `"low_battery_count": 0.0 if lb_cnt is None or pd.isna(lb_cnt) else float(lb_cnt)`
       - `"low_battery_ratio": 0.0 if lb_rat is None or pd.isna(lb_rat) else float(lb_rat)`
   - Giữ nguyên logic `build_watermark_rows`: hàm đã tạo watermark riêng `max(hour_ts) + 1 giờ` cho từng `system_id` và 1 bản ghi tổng hợp `system_id=""`.
3. Sửa `batch/dags/daily_batch_dag.py`:
   - `silver_to_gold` BashOperator: nếu `BATCH_SKIP_PROFILE_24H=true`, truyền `--skip-profile`:
     ```bash
     cd /opt/workspace && python -m batch.silver_to_gold --date {{ ds }} $([ "${BATCH_SKIP_PROFILE_24H:-true}" = "true" ] && echo "--skip-profile")
     ```
   - `forecast_features` BashOperator: nếu `BATCH_SKIP_ML_FEATURES=true` thì bỏ qua cleanly (exit 0 + log thông báo):
     ```bash
     cd /opt/workspace && if [ "${BATCH_SKIP_ML_FEATURES:-true}" = "true" ]; then echo "Skipping forecast_features (BATCH_SKIP_ML_FEATURES=true)"; else python -m batch.forecast_features --date {{ ds }}; fi
     ```
4. Cập nhật `batch/tests/test_bat_t6.py`:
   - Cập nhật `expected_flow_cols` trong `test_gold_to_clickhouse_mapping_and_watermark` thêm 5 cột mới (`operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`).
   - Thêm 1 dòng trạm ảo `veo-nyc` (`is_virtual=True`, `h3_cell="882a100d63fffff"`, `avg_low_battery_count=2.5`, `avg_low_battery_ratio=0.2`) và kiểm tra:
     - Mapping đúng sang `station_flow_batch`.
     - `batch_watermark` có mốc T riêng cho `lyft_nyc` và `veo-nyc`.

### Interface Contracts
- `hourly_df_to_flow_batch_rows` trả `list[dict]` khớp chính xác 17 cột của `bigdata.station_flow_batch`.
- `build_watermark_rows` trả 1 dòng/mỗi `system_id` + 1 dòng global `system_id=""`.

### Expected Results
- Khi chạy `./venv/bin/python -m batch.gold_to_clickhouse --date <YYYY-MM-DD>`, `bigdata.station_flow_batch` nhận cả trạm thật và trạm ảo kèm thông tin H3/operator/pin yếu, và `bigdata.batch_watermark` có mốc T riêng cho từng hệ thống.
- DAG Airflow chạy không bị chặn bởi `forecast_features` khi `BATCH_SKIP_ML_FEATURES=true`.

### Acceptance Criteria
- [ ] `hourly_df_to_flow_batch_rows` xử lý an toàn cả `station_hourly` cũ (thiếu 6 cột mới) lẫn mới.
- [ ] `bigdata.batch_watermark` có dòng riêng cho từng `system_id` (`lyft_nyc`, `veo-nyc`, `veo-nyq`).
- [ ] `daily_batch_dag.py` bỏ qua `forecast_features` khi `BATCH_SKIP_ML_FEATURES=true`.
- [ ] Toàn bộ `batch/tests/` pass 100%.

### Testing Requirements
```bash
./venv/bin/python -m unittest batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v
# Kiểm tra dry-run không cần ClickHouse:
./venv/bin/python -m batch.gold_to_clickhouse --dry-run
```

### Potential Risks
- `bool(float("nan"))` trong Python trả **`True`**! Vì vậy với cột `is_virtual`, kiểm tra `val = r.get("is_virtual"); is_virt = 0 if val is None or pd.isna(val) else (1 if bool(val) else 0)`.
- Nếu ClickHouse đang chạy volume cũ chưa áp `001_multimodal_extension.sql`, `ch_writer.insert_rows` sẽ ném `ValueError: Bảng station_flow_batch không có cột: [...]` → đảm bảo chạy migration của `EXT-05` trước khi chạy `gold_to_clickhouse.py`.

### Completion Checklist
- [ ] Đã sửa `batch/config.py`, `batch/gold_to_clickhouse.py`, `batch/dags/daily_batch_dag.py`.
- [ ] Đã cập nhật và pass `batch/tests/test_bat_t6.py`.
- [ ] Đã kiểm tra `--dry-run`.
