### Task ID and Name
**EXT-10 (`SRV-T6`) — Cập nhật Query Fusion `v_station_flow_hourly`, lọc Telegram chỉ gửi Citi Bike, và đối soát tay**

### Objective
Cập nhật view Query Fusion `bigdata.v_station_flow_hourly` trong `serving/clickhouse/init/040_serving.sql` để trả thêm các cột mở rộng (`operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`), cập nhật `serving/grafana/provisioning/alerting/rules.yaml` để **Telegram tạm chỉ gửi cho Citi Bike (`lyft_nyc`)**, và thực hiện đối soát tay Query Fusion cho **1 trạm thật** và **1 trạm ảo**.

### Prerequisites
- `EXT-05` đã hoàn thành (`v_dim_station`, `station_flow_batch` có cột mới).
- `EXT-07` đã hoàn thành (`station_latest`, `station_status_rt` có trạm ảo).
- `EXT-09` đã hoàn thành (`station_flow_batch`, `batch_watermark` có dữ liệu trạm thật & ảo).

### Files to Modify
- `serving/clickhouse/init/040_serving.sql`
- `serving/grafana/provisioning/alerting/rules.yaml`
- `serving/tests/test_serving_units.py`

### Files to Create
- Không tạo file mới (có thể tạo ghi chú kết quả đối soát tay trong báo cáo nếu nhóm yêu cầu).

### Implementation Steps
1. **Nhắc lại**: **KHÔNG** viết dấu `;` trong bất kỳ dòng comment `-- ...` nào của `040_serving.sql`!
2. Sửa `bigdata.v_station_flow_hourly` trong `serving/clickhouse/init/040_serving.sql`:
   - Nhánh `batch` (trước `UNION ALL`): select thêm:
     ```sql
     b.operator                 AS operator,
     b.h3_cell                  AS h3_cell,
     b.is_virtual               AS is_virtual,
     toFloat64(b.low_battery_count) AS low_battery_count,
     toFloat64(b.low_battery_ratio) AS low_battery_ratio,
     ```
     (và thêm 5 cột đó vào subquery `FROM bigdata.station_flow_batch FINAL`).
   - Nhánh `realtime` (sau `UNION ALL`):
     - `LEFT JOIN bigdata.v_dim_station AS d USING (system_id, station_id)` để lấy `operator`, `h3_cell`, `is_virtual` mà **không cần đổi schema `station_flow_rt`**!
     - Cụ thể select thêm:
       ```sql
       any(d.operator)            AS operator,
       any(d.h3_cell)             AS h3_cell,
       max(d.is_virtual)          AS is_virtual,
       toFloat64(0)               AS low_battery_count,
       toFloat64(0)               AS low_battery_ratio,
       ```
     - *(Ghi chú: `d.operator` nếu rỗng cho dữ liệu cũ có thể bọc `multiIf(any(d.operator) != '', any(d.operator), r.system_id = 'lyft_nyc', 'citibike', startsWith(r.system_id, 'veo-'), 'veo', r.system_id = 'lime_new_york', 'lime', r.system_id)`.)*
   - Giữ nguyên logic `WHERE b.hour_ts < w.watermark_ts` và `WHERE r.hour_ts >= w.watermark_ts` để không bao giờ trùng giờ giữa `'batch'` và `'realtime'`.
3. Sửa `serving/grafana/provisioning/alerting/rules.yaml`:
   - **Rule A** (`uid: fg5nyjk4udcsgc`, `Rule A: có alert critical chưa resolved`): thêm dòng `AND system_id = 'lyft_nyc'` trong `WHERE`.
   - **Rule C** (`uid: bg5nz9da5oc1sf`, `Rule C: tỷ lệ trạm không hoạt động tăng cao`): thêm dòng `WHERE system_id = 'lyft_nyc'` trước `GROUP BY system_id`.
   - **Rule B** (heartbeat pipeline): giữ nguyên (giám sát hạ tầng chung).
   - **Rule D/E** (ML-09): giữ nguyên (nằm ngoài phạm vi).
4. Mở rộng `serving/tests/test_serving_units.py`:
   - Test `test_alert_rules_telegram_citibike_only`: parse `rules.yaml` bằng `yaml.safe_load`, khẳng định `rawSql` của Rule A (`fg5nyjk4udcsgc`) và Rule C (`bg5nz9da5oc1sf`) đều chứa `system_id = 'lyft_nyc'`.
   - Test `test_v_station_flow_hourly_exposes_multimodal_cols`: kiểm tra `040_serving.sql` chứa `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` trong `v_station_flow_hourly`.
5. *(Khi Docker ClickHouse đang chạy)*: áp lại `040_serving.sql`:
   ```bash
   ./venv/bin/python -m serving.libs.ch_writer.ch_writer serving/clickhouse/init
   ```
   và chạy 4 câu SQL đối soát tay ở Mục 2.3 của `05_testing_specification.md` cho **1 trạm thật** (`lyft_nyc`) và **1 trạm ảo** (`veo-nyc:<h3_cell>`).

### Interface Contracts
- `bigdata.v_station_flow_hourly(t_from, t_to)` trả các cột:
  `system_id`, `station_id`, `hour_ts`, `bikes_in`, `bikes_out`, `net_flow`, `avg_bikes`, `empty_minutes`, `full_minutes`, `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`, `source`.

### Expected Results
- Query Fusion ghép mượt Batch (< T) và Real-time (>= T) cho cả Citi Bike và Veo, kèm đủ cột `operator`, `h3_cell`, `district` (khi join `v_dim_station`).
- Telegram chỉ nhận cảnh báo từ `lyft_nyc`.

### Acceptance Criteria
- [ ] `v_station_flow_hourly` chạy không lỗi trong ClickHouse và trả đủ cột mở rộng.
- [ ] Không có giờ nào bị trùng giữa `source='batch'` và `source='realtime'` cho cùng `(system_id, station_id)`.
- [ ] Đối soát tay khớp `bikes_in` và `bikes_out` cho **1 trạm thật** và **1 trạm ảo** (xem `05_testing_specification.md` Mục 2.3).
- [ ] Rule A & Rule C trong `rules.yaml` lọc `system_id = 'lyft_nyc'`.
- [ ] `serving/tests/test_serving_units.py` pass 100%.

### Testing Requirements
```bash
./venv/bin/python -m pytest serving/tests/test_serving_units.py -q
```
Và chạy bộ 4 truy vấn đối soát tay trên ClickHouse (`05_testing_specification.md` Mục 2.3).

### Potential Risks
- Trong ClickHouse, hai nhánh `UNION ALL` **bắt buộc** khớp chính xác thứ tự, số lượng và kiểu dữ liệu tương thích của từng cột (nhất là `Nullable(String)` vs `String` cho `h3_cell`, `UInt8` cho `is_virtual`, `Float64` cho `low_battery_count`/`low_battery_ratio`). Hãy test trực tiếp trên ClickHouse!
- Lệch `TRUCK_DELTA_THRESHOLD` (`8` vs `15`) có thể khiến tổng thuê/trả của Batch và Speed khác nhau nếu so chéo cùng 1 giờ — khi đối soát tay Query Fusion, **luôn so nhánh `'batch'` với `station_flow_batch` trước T và nhánh `'realtime'` với `station_flow_rt` từ T trở đi** (đã ghi ở Q4).

### Completion Checklist
- [ ] Đã cập nhật `serving/clickhouse/init/040_serving.sql`.
- [ ] Đã cập nhật `serving/grafana/provisioning/alerting/rules.yaml`.
- [ ] Đã cập nhật và pass `serving/tests/test_serving_units.py`.
- [ ] *(Khi Docker chạy)*: đã áp DDL và lưu bằng chứng đối soát tay 1 trạm thật + 1 trạm ảo.
