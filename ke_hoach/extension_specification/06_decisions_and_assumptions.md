# 06 — Quyết định kỹ thuật, giả định, câu hỏi mở và rủi ro

## 1. Các quyết định kỹ thuật (ADRs)

### ADR-001: Tách `VirtualStationAggregator` thành tiến trình Python độc lập
- **Bối cảnh**: Cần gom `free_bike_status` thành ô H3 res 8 rồi đưa vào `station.status` theo PDF mục 3.
- **Quyết định**: Tạo `speed/jobs/virtual_station_aggregator.py` (Python + `confluent-kafka` + `h3>=4.1,<5`), đọc `vehicle.status` và ghi `station.status` + `station.info`.
- **Lý do**: Giữ Job A, Silver, Gold, Query Fusion dùng chung 1 luồng trạm; nhẹ tài nguyên hơn Spark job thứ 2; bảo toàn `vehicle.status` thô trong Bronze để replay; khớp hoàn toàn sơ đồ PDF mục 3.

### ADR-002: Giữ tương thích ngược `bike_id` và thêm `vehicle_id` trong `FreeBikeStatus`
- **Bối cảnh**: Code hiện tại (`common/schemas/free_bike_status.py`) dùng `bike_id`, còn PDF mục 4 ghi `vehicle_id`.
- **Quyết định**: Thêm `vehicle_id: Optional[str] = None` (tự động đồng bộ từ `bike_id` qua `@model_validator` và chấp nhận cả `bike_id` GBFS 2.x lẫn `vehicle_id` GBFS 3.0). Sửa `FreeBikeStatusEnvelope.key()` dùng `vehicle_id or bike_id` và thêm `FreeBikeStatusEnvelope` vào `AnyEnvelope`.
- **Lý do**: Đạt đúng tên trường trong PDF mà không phá vỡ bất kỳ dữ liệu `out/*.jsonl` hay test cũ nào.

### ADR-003: `num_docks_available` chuyển sang `Nullable` ở toàn tuyến
- **Bối cảnh**: PDF mục 4 yêu cầu để `num_docks_available = null` (không để `0`) để tránh kích hoạt cảnh báo `FULL`.
- **Quyết định**: Chuyển `num_docks_available` thành `Optional[int]` (Pydantic/Python) và `Nullable(UInt16)` (ClickHouse `station_latest`, `station_status_rt`). Trong Job A và `silver_to_gold.py`, trạm thật vẫn có giá trị số nguyên; trạm ảo giữ `None`/`NULL` và không bao giờ tính `FULL` hay `zero_dock_minutes`.
- **Lý do**: Ngăn lỗi cảnh báo giả ở gốc thay vì chỉ che ở UI.

### ADR-004: Đếm ô 0 xe bằng `prev_active_cells` (phát 0 một lần khi chuyển từ >0 sang 0)
- **Bối cảnh**: PDF yêu cầu phát bản ghi `0` cho ô từng có xe mà nay trống, nhưng bỏ qua nếu chu kỳ lỗi hoặc số xe sụt bất thường.
- **Quyết định**: Khi ô đang có `> 0` xe khả dụng chuyển sang `0`, phát đúng 1 bản ghi `bikes=0` rồi gỡ ô khỏi `prev_active_cells` (giữ trong `emitted_info_cells`). Bật Anomaly Guard mặc định `min_count_ratio = 0.5` sau khi có ≥ 3 snapshot lịch sử.
- **Lý do**: Tránh spam vô hạn hàng trăm bản ghi `0` mỗi phút cho các ô đã trống lâu, đồng thời đảm bảo `station_latest` và Query Fusion ghi nhận đúng thời điểm ô cạn xe.

### ADR-005: Giữ song song quy tắc `district.py` cho trạm thật và quy tắc PDF cho trạm ảo
- **Bối cảnh**: PDF ghi Veo theo `system_id` (`veo-nyc`→Bronx, `veo-nyq`→Queens), Lime tạm chia theo `lat = 40.79`. Trong khi đó `serving/boostrap/district.py` có đường ranh giới `BRONX_SOUTH_LAT = 40.798` đạt ≥ 99% chính xác trên trạm có nhãn.
- **Quyết định**: Trong `resolve_district(..., system_id=None)`: khi `system_id` là `veo-nyc`/`veo-nyq` dùng mapping cứng; khi `system_id == "lime_new_york"` và không có tiền tố tên trạm `[Bronx]`/`[Queens]` dùng ngưỡng `lat >= 40.79` đúng theo PDF. Với `lyft_nyc` giữ nguyên 100% logic cũ để không ảnh hưởng test độ chính xác.

### ADR-006: Hiển thị pin yếu trên bản đồ từ cột riêng thay vì spam `alerts_log`
- **Bối cảnh**: Dữ liệu mẫu Lime có 568 xe dưới 5 km; nếu mọi xe/ô pin yếu đều ghi `alerts_log`, bảng sẽ tràn ngập.
- **Quyết định**: Tính `low_battery_count` và `low_battery_ratio` trên từng ô trạm ảo (`0 < current_range_meters < 5000`), lưu thẳng vào `station_latest`, `station_status_rt`, `station_hourly`, `station_flow_batch`, và hiển thị trên Bản đồ pin yếu Grafana. Telegram **chỉ gửi cho `lyft_nyc`**.

### ADR-007: Dùng thư viện `h3>=4.1,<5` (API v4)
- **Bối cảnh**: `h3` chưa có trong repo; API v3 (`geo_to_h3`/`h3_to_geo`) và v4 (`latlng_to_cell`/`cell_to_latlng`) khác nhau hoàn toàn.
- **Quyết định**: Ghim `h3>=4.1,<5` và chỉ dùng `h3.latlng_to_cell(lat, lon, 8)` và `h3.cell_to_latlng(cell)`.

### ADR-008: Không sửa `ml/` và `gbfs_simulator/`
- **Quyết định**: Hai module này đã tồn tại độc lập và nằm ngoài phạm vi đợt 22–25/12. Dùng cờ `BATCH_SKIP_ML_FEATURES=true` để `daily_batch_dag.py` bỏ qua `forecast_features` trong đợt mở rộng mà không xóa code.

---

## 2. Giả định (Assumptions)

1. **Điều khoản & tính khả dụng của Lime**: Giả định mặc định `ENABLE_LIME=false` cho tới khi nhóm xác nhận điều khoản GBFS của Lime và kiểm tra feed live ngày 22/12. Nếu bật `ENABLE_LIME=true`, code đã sẵn sàng.
2. **Định dạng feed `vehicle_types` của Veo**: Chưa có mẫu `vehicle_types` của Veo trong `data/raw/` hoặc `out/`; giả định `vehicle_types` tuân theo chuẩn GBFS 2.2 (`data.vehicle_types[{vehicle_type_id, form_factor}]`). Đã có fallback `"unknown"` nếu feed không tồn tại.
3. **Cách xác định "ô thường có từ 10 xe trở lên"**: PDF không định nghĩa công thức chính xác. Tài liệu này chốt tạm bằng `statistics.median(state.recent_bikes) >= 10` trên cửa sổ tối đa 60 chu kỳ gần nhất (chỉ kích hoạt sau khi có ≥ 3 mẫu).
4. **Ngưỡng Anomaly Guard**: PDF ghi *"ít bất thường"*, không cho số cụ thể. Tài liệu này đề xuất `total_raw == 0` hoặc `total_raw < 0.5 * median(20 snapshot gần nhất)` (cấu hình được qua `--min-count-ratio`).
5. **Tâm ô H3 cho `dim_station`**: Dùng `h3.cell_to_latlng(h3_cell)` làm tọa độ `(lat, lon)` đại diện của trạm ảo.
6. **Chính sách xử lý `raw.http_response` có chứa `rental_uris`**: Quy tắc bỏ `rental_uris` áp dụng bắt buộc cho dữ liệu chuẩn hóa `vehicle.status` (và Bronze/Silver `vehicle_status`). Nếu người vận hành bật cờ `--raw`, `raw.http_response` vẫn giữ nguyên HTTP body gốc đúng thiết kế của `RawEnvelope` (xem Q2 bên dưới).

---

## 3. Câu hỏi chưa giải quyết (Unresolved Questions)

| ID | Câu hỏi | Tác động | Cách xử lý tạm trong spec |
| :--- | :--- | :--- | :--- |
| Q1 | Nhóm có chốt bật **Lime (`lime_new_york`)** sau khi đọc điều khoản GBFS ngày 22/12 không? | Quyết định có hiển thị panel so sánh Lime vs Veo (`EXT-12`) hay không. | Mặc định `ENABLE_LIME=false`, chuẩn bị sẵn cấu hình bật bằng 1 biến env. |
| Q2 | Có cần xóa `rental_uris` ngay cả trong **`raw.http_response`** (khi chạy `--raw`), hay chỉ trong `vehicle.status` chuẩn hóa? | Ảnh hưởng riêng tư nếu chia sẻ tập raw công khai (ví dụ lên HuggingFace qua `scripts/push_to_hf.py`). | Bỏ `rental_uris` ở `normalize_free_bike` (`vehicle.status`) và Silver `vehicle_status`; không khuyến nghị bật `--raw` cho Veo khi chưa chốt. |
| Q3 | Trạm ảo có cần phát alert **`LOW_BATTERY`** vào bảng `alerts_log` không (ngoài hiển thị trên Bản đồ pin yếu)? Nếu có thì ngưỡng là số xe hay tỷ lệ %? | Ảnh hưởng số dòng `alerts_log` và dashboard `trang_thai.json`. | Chưa emit `LOW_BATTERY` cho trạm ảo vào `alerts_log`; hiển thị qua bản đồ pin yếu từ `low_battery_count` / `low_battery_ratio`. |
| Q4 | Có nên đồng bộ **`TRUCK_DELTA_THRESHOLD`** giữa Batch (`8` trong `batch/config.py`) và Speed (`15` trong `speed/config.yaml`) không? | Nếu lệch, số lượt thuê/trả của cùng 1 trạm thật có thể khác nhau giữa nhánh Batch và Speed khi kiểm tra Query Fusion. | **Không tự ý đổi** ngưỡng trong đợt này; ghi chú rõ khi đối soát tay `EXT-10` (so sánh Batch với Batch view, Speed với Speed view trước khi ghép). |
| Q5 | Định nghĩa `typical_bikes >= 10` dùng **median** (60 chu kỳ), **mean**, hay **max**? | Quyết định độ nhạy ghi `alerts_log` cho trạm ảo. | Chốt tạm `median(recent_bikes)` (tối đa 60 mẫu, ít nhất 3 mẫu), dễ chỉnh trong `speed/lib/rules.py`. |
| Q6 | Có cần ghi **giá trị `vehicle_types` cụ thể** của Veo Bronx/Queens (`vehicle_type_id`: `1`, `3`, `4`) vào tài liệu fallback nếu endpoint không có `vehicle_types`? | Ảnh hưởng bộ lọc `vehicle_type` trên Grafana (`EXT-11`). | Dùng `vehicle_types` từ `gbfs.json` tại runtime; nếu thiếu thì giữ `"unknown"` thay vì đoán bừa `1`/`3`/`4`. |
| Q7 | Có phải giữ lại dữ liệu `out/` cũ và `data/raw/` cũ chứa `bird-new-york` và `rental_uris` hay không? | Không ảnh hưởng runtime nếu chỉ dùng topic mới. | Không xóa file cũ; chỉ ngừng poll `bird-new-york`. |

---

## 4. Rủi ro kỹ thuật & biện pháp giảm thiểu

| Rủi ro | Mức độ | Giảm thiểu |
| :--- | :--- | :--- |
| Lệch giữa `serving/clickhouse/init/*.sql` và volume ClickHouse đã có dữ liệu | Cao | Cung cấp script `serving/clickhouse/migrations/001_multimodal_extension.sql` idempotent; `ClickHouseSink` tự kiểm tra `DESCRIBE TABLE`. |
| Trạm ảo bị spam cảnh báo `FULL` hoặc `DISCONNECTED` | Cao | Chuyển `num_docks_available` thành `NULL`, sửa điều kiện `FULL`, lọc `alerts_log` ảo ≥ 10 xe, lọc Telegram `system_id = 'lyft_nyc'`. |
| `station_status` mất dữ liệu do `last_reported` null ở Veo | Cao | Trong `normalize_free_bike`: gán `last_reported = to_dt(b.get("last_reported")) or to_dt(feed.get("last_updated"))`. |
| `parse_silver_row_fast` reject trạm ảo có `num_docks_available=None` | Trung bình | Đổi sang `_optional_nonneg_int` trong `EXT-08` kèm unit test. |
| Poller gọi Veo mỗi 5s vì `ttl=0` gây 429/ban IP | Cao | Nâng `MIN_GBFS_POLL_INTERVAL = 60` trong `EXT-02`. |
| `h3` chưa có trong Docker image `speed` / `venv` | Trung bình | Thêm `h3>=4.1,<5` vào `requirements.txt` và rebuild image `spark-speed` / `virtual-station-aggregator`. |
| `daily_batch_dag.py` chạy `forecast_features` mất thời gian hoặc lỗi | Thấp | Thêm env `BATCH_SKIP_ML_FEATURES=true` trong `EXT-09`. |
| `batch/tests/test_batch_pipeline.py:258` fail sau khi bật `vehicle.status` | Chắc chắn xảy ra | Đã chỉ đích danh trong `EXT-04` để agent cập nhật ngay. |
| Dữ liệu báo cáo chỉ ~3 ngày mùa đông dịp Giáng sinh | Lưu ý nghiệp vụ | Ghi rõ giới hạn trong báo cáo cuối cùng (PDF mục 5 & 10). |
| `serving/grafana/dashboards/my-dashboard.json` dùng `argMax(num_bikes_available, event_ts)` trên `station_latest` | Thấp | Không ảnh hưởng khi có trạm ảo, nhưng dashboard mới `multimodal_map.json` nên dùng `station_latest FINAL` để khớp chuẩn `040_serving.sql`. |
