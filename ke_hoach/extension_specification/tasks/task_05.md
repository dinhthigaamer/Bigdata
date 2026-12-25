### Task ID and Name
**EXT-05 (`SRV-E1`) — Cập nhật ClickHouse DDL, tạo script migration idempotent và cập nhật quy tắc vùng `district.py`**

### Objective
Cập nhật schema ClickHouse cho phép `num_docks_available` là `Nullable(UInt16)` và bổ sung các cột `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` cho các bảng Serving/RT/Batch, cung cấp migration SQL idempotent cho volume cũ, và cập nhật `serving/boostrap/district.py` + `load_dim_station.py` áp dụng quy tắc vùng cho Veo (theo `system_id`) và Lime (theo vĩ độ `40.79`).

### Prerequisites
- `EXT-01` đã hoàn thành (`common/virtual_station.py` có `VEO_SYSTEM_DISTRICT`, `LIME_BRONX_LAT_SPLIT`).

### Files to Modify
- `serving/clickhouse/init/010_realtime.sql`
- `serving/clickhouse/init/020_batch.sql`
- `serving/clickhouse/init/040_serving.sql`
- `serving/boostrap/district.py`
- `serving/boostrap/load_dim_station.py`
- `serving/tests/test_serving_units.py`

### Files to Create
- `serving/clickhouse/migrations/001_multimodal_extension.sql`

### Implementation Steps
1. **Cảnh báo bắt buộc**: `apply_ddl` tách câu lệnh SQL theo dấu `;` → **TUYỆT ĐỐI KHÔNG viết dấu `;` trong bất kỳ dòng comment `-- ...` nào!**
2. Sửa `serving/clickhouse/init/010_realtime.sql`:
   - `bigdata.dim_station`: thêm 3 cột sau `region_id`:
     ```sql
     operator        LowCardinality(String)         DEFAULT '',
     h3_cell         Nullable(String),
     is_virtual      UInt8                          DEFAULT 0,
     ```
   - `bigdata.station_latest`:
     - Đổi `num_docks_available UInt16 DEFAULT 0,` → `num_docks_available Nullable(UInt16) DEFAULT NULL,`
     - Thêm 5 cột:
       ```sql
       operator                 LowCardinality(String) DEFAULT '',
       h3_cell                  Nullable(String),
       is_virtual               UInt8                  DEFAULT 0,
       low_battery_count        Nullable(UInt16)       DEFAULT NULL,
       low_battery_ratio        Nullable(Float32)      DEFAULT NULL,
       ```
   - `bigdata.station_status_rt`: áp dụng thay đổi y hệt `station_latest`.
3. Sửa `serving/clickhouse/init/020_batch.sql`:
   - `bigdata.station_flow_batch`: thêm 5 cột trước `computed_at`:
     ```sql
     operator          LowCardinality(String) DEFAULT '',
     h3_cell           Nullable(String),
     is_virtual        UInt8                  DEFAULT 0,
     low_battery_count Float32                DEFAULT 0,
     low_battery_ratio Float32                DEFAULT 0,
     ```
4. Sửa `serving/clickhouse/init/040_serving.sql`:
   - Cập nhật `bigdata.v_dim_station` trả thêm `s.operator AS operator`, `s.h3_cell AS h3_cell`, `s.is_virtual AS is_virtual`. *(Giữ nguyên logic `LEFT JOIN station_district` và cột `district`.)*
   - *(Lưu ý: việc mở rộng `v_station_flow_hourly` sẽ làm ở `EXT-10`.)*
5. Tạo `serving/clickhouse/migrations/001_multimodal_extension.sql` chứa đúng các câu lệnh `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` và `MODIFY COLUMN` từ Mục 7.2 của `03_technical_specification.md`.
6. Sửa `serving/boostrap/district.py`:
   - Import `LIME_BRONX_LAT_SPLIT`, `VEO_SYSTEM_DISTRICT` từ `common.virtual_station`.
   - Đổi chữ ký:
     ```python
     def resolve_district(
         name: Optional[str],
         region_id: Optional[str],
         lat: Optional[float],
         lon: Optional[float],
         system_id: Optional[str] = None,
     ) -> tuple[str, str]:
     ```
   - Thứ tự ưu tiên mới:
     1. Nếu `system_id in VEO_SYSTEM_DISTRICT`: return `(VEO_SYSTEM_DISTRICT[system_id], "system_id")`.
     2. Nếu tên có tiền tố `[Bronx]`, `[Queens]`, ...: return `(borough, "name")`.
     3. Nếu `system_id == "lime_new_york"` và `lat is not None`: return `("Bronx" if lat >= LIME_BRONX_LAT_SPLIT else "Queens", "lime_lat")`.
     4. Nếu `region_id` nằm trong `REGION_DISTRICT`: return `(REGION_DISTRICT[str(region_id)], "region")`.
     5. Ngược lại: return `(district_from_coords(lat, lon), "coords")`.
7. Sửa `serving/boostrap/load_dim_station.py`:
   - Trong `assign_districts`: truyền `system_id=system_id` vào `resolve_district(name, region_id, lat, lon, system_id=system_id)`.
   - Trong `COLS`: bổ sung `operator`, `h3_cell`, `is_virtual` (trong `to_row`: mặc định `operator = d.get("operator") or get_operator(d["system_id"])`, `is_virtual = 1 if d.get("is_virtual") else 0`).
8. Mở rộng `serving/tests/test_serving_units.py`:
   - Test `resolve_district` với `veo-nyc` (bất kể tọa độ → `Bronx`), `veo-nyq` → `Queens`, `lime_new_york` không prefix với `lat=40.79` → `Bronx` và `lat=40.789` → `Queens`.
   - Test DDL chứa `num_docks_available Nullable(UInt16)` trong `station_latest` và `station_status_rt`, và chứa `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`.
   - Test `001_multimodal_extension.sql` không có dấu `;` trong dòng comment.

### Interface Contracts
- `bigdata.dim_station`: có `operator`, `h3_cell`, `is_virtual`.
- `bigdata.station_latest`, `bigdata.station_status_rt`: `num_docks_available` là `Nullable(UInt16)`, có `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`.
- `bigdata.station_flow_batch`: có `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio`.
- `bigdata.v_dim_station`: select đủ `system_id, station_id, name, lat, lon, capacity, region_id, district, operator, h3_cell, is_virtual`.

### Expected Results
- Cả dựng mới ClickHouse (`init/*.sql`) và nâng cấp volume cũ (`migrations/001_multimodal_extension.sql`) đều cho cùng cấu trúc bảng.
- `load_dim_station --districts-only` gán chính xác `Bronx` cho `veo-nyc`, `Queens` cho `veo-nyq`, và đúng quy tắc `40.79` cho trạm ảo Lime.

### Acceptance Criteria
- [ ] Tất cả file SQL không có dấu `;` trong comment.
- [ ] `num_docks_available` cho phép lưu `NULL` trong `station_latest` và `station_status_rt`.
- [ ] `serving/tests/test_serving_units.py` pass 100% (kể cả `test_district_accuracy_on_labelled_lime_stations` và `test_dashboards_reference_existing_tables`).
- [ ] *(Khi Docker ClickHouse chạy)*: áp `001_multimodal_extension.sql` thành công 2 lần liên tiếp không lỗi.

### Testing Requirements
```bash
./venv/bin/python -m pytest serving/tests/test_serving_units.py -q
# Khi ClickHouse đang chạy:
./venv/bin/python -m serving.libs.ch_writer.ch_writer serving/clickhouse/migrations
```

### Potential Risks
- Thư mục có tên chính tả gốc là **`serving/boostrap/`** (không phải `bootstrap`); không đổi tên thư mục.
- `ch_writer.apply_ddl` sẽ chạy lại các file `init/*.sql` khi `serving-init` khởi động; trên volume cũ, `CREATE TABLE IF NOT EXISTS` **KHÔNG** thêm cột mới → bắt buộc chạy `migrations/001_multimodal_extension.sql` khi nâng cấp volume cũ.
- `MODIFY COLUMN num_docks_available Nullable(UInt16)` trong ClickHouse an toàn với dữ liệu `UInt16` hiện có (chúng được giữ nguyên số cũ).

### Completion Checklist
- [ ] Đã sửa `010_realtime.sql`, `020_batch.sql`, `040_serving.sql`.
- [ ] Đã tạo `serving/clickhouse/migrations/001_multimodal_extension.sql`.
- [ ] Đã sửa `serving/boostrap/district.py` và `load_dim_station.py`.
- [ ] Đã bổ sung và pass `serving/tests/test_serving_units.py`.
