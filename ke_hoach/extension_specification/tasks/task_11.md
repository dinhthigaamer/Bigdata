### Task ID and Name
**EXT-11 (`SRV-E2`) — Dashboard Grafana: Bản đồ micromobility chung & Bản đồ pin yếu**

### Objective
Tạo dashboard Grafana mới `serving/grafana/dashboards/multimodal_map.json` hiển thị **Bản đồ micromobility chung** (gộp trạm Citi Bike và trạm ảo H3, lọc theo hãng, vùng, loại xe) và **Bản đồ pin yếu** (các ô trạm ảo cần thay pin trước theo tầm chạy `< 5 km`), giữ nguyên toàn bộ dashboard cũ.

### Prerequisites
- `EXT-05` đã hoàn thành (`v_dim_station`, `station_latest` có đủ cột mở rộng).
- `EXT-07` đã hoàn thành (có dữ liệu trạm ảo & `low_battery_count`/`low_battery_ratio` trong `station_latest`).
- *(Tùy chọn)* `EXT-10` đã hoàn thành để xem cùng số liệu Query Fusion.

### Files to Modify
- `serving/tests/test_serving_units.py` (kiểm tra dashboard JSON hợp lệ)

### Files to Create
- `serving/grafana/dashboards/multimodal_map.json`

### Implementation Steps
1. Tham khảo cấu trúc datasource/geomap/templating từ `serving/grafana/dashboards/batch_fusion.json` và `serving/grafana/dashboards/my-dashboard.json`:
   - Datasource UID: **`clickhouse-ds`** (`type: grafana-clickhouse-datasource`).
   - Dashboard `uid`: `"multimodal-map"`.
   - Dashboard `title`: `"Bản đồ micromobility chung & Pin yếu"`.
2. Khai báo biến template (`templating.list`):
   - `operator` (multi, includeAll, default All):
     `SELECT DISTINCT operator FROM bigdata.v_dim_station WHERE operator != '' ORDER BY operator`
   - `district` (multi, includeAll, default All):
     `SELECT DISTINCT district FROM bigdata.v_dim_station ORDER BY district`
   - `system_id` (multi, includeAll, default All):
     `SELECT DISTINCT system_id FROM bigdata.station_latest FINAL ORDER BY system_id`
   - `vehicle_type` (multi, includeAll, default All):
     `SELECT DISTINCT arrayJoin(mapKeys(vehicle_types_available)) AS vt FROM bigdata.station_latest FINAL ORDER BY vt`
3. Tạo các panels (sử dụng `station_latest FINAL` join `v_dim_station`):
   - **Row 1 — KPI Stat Panels**:
     1. Tổng số xe Citi Bike (`lyft_nyc`, `sum(num_bikes_available)`).
     2. Tổng số xe Veo Bronx (`veo-nyc`).
     3. Tổng số xe Veo Queens (`veo-nyq`).
     4. Tổng số xe pin yếu (`sumIf(coalesce(low_battery_count, 0), is_virtual = 1)`).
   - **Row 2 — Bản đồ micromobility chung (`geomap`, bắt buộc)**:
     ```sql
     SELECT
         d.system_id AS system_id,
         d.operator AS operator,
         d.district AS district,
         d.station_id AS station_id,
         d.name AS name,
         d.lat AS lat,
         d.lon AS lon,
         d.is_virtual AS is_virtual,
         l.num_bikes_available AS bikes,
         l.num_docks_available AS docks,
         l.num_ebikes_available AS ebikes,
         coalesce(l.low_battery_count, 0) AS low_battery_count,
         coalesce(l.low_battery_ratio, 0) AS low_battery_ratio,
         l.event_ts AS event_ts
     FROM bigdata.station_latest FINAL AS l
     INNER JOIN bigdata.v_dim_station AS d USING (system_id, station_id)
     WHERE d.operator IN (${operator:singlequote})
       AND d.district IN (${district:singlequote})
       AND l.system_id IN (${system_id:singlequote})
       AND (
           hasAny(mapKeys(l.vehicle_types_available), [${vehicle_type:singlequote}])
           OR l.num_bikes_available = 0
       )
     ```
     - Cấu hình `geomap`: map center NYC (`lat: 40.76`, `lon: -73.92`, `zoom: 11`), layer markers tô màu theo `operator` hoặc `bikes` và kích thước theo `bikes`.
   - **Row 3 — Bản đồ pin yếu (`geomap`, nên làm)**:
     ```sql
     SELECT
         d.system_id AS system_id,
         d.operator AS operator,
         d.district AS district,
         d.h3_cell AS h3_cell,
         d.lat AS lat,
         d.lon AS lon,
         l.num_bikes_available AS bikes,
         l.low_battery_count AS low_battery_count,
         l.low_battery_ratio AS low_battery_ratio,
         l.event_ts AS event_ts
     FROM bigdata.station_latest FINAL AS l
     INNER JOIN bigdata.v_dim_station AS d USING (system_id, station_id)
     WHERE l.is_virtual = 1
       AND coalesce(l.low_battery_count, 0) > 0
       AND d.operator IN (${operator:singlequote})
       AND d.district IN (${district:singlequote})
       AND l.system_id IN (${system_id:singlequote})
     ORDER BY l.low_battery_count DESC
     ```
   - **Row 4 — Bảng Top 20 ô H3 cần thay pin trước (`table`)**:
     Cùng nguồn với Bản đồ pin yếu, hiển thị `operator`, `district`, `h3_cell`, `bikes`, `low_battery_count`, `round(low_battery_ratio * 100, 1) AS pct_low_battery`, `event_ts`, `LIMIT 20`.
4. Xác minh JSON hợp lệ bằng Python và chạy `test_dashboards_reference_existing_tables` trong `serving/tests/test_serving_units.py`.

### Interface Contracts
- Nguồn dữ liệu: `bigdata.station_latest`, `bigdata.v_dim_station`.
- Datasource UID: `clickhouse-ds`.
- Tự động nạp bởi Grafana provisioning (`serving/grafana/provisioning/dashboards/dashboards.yml` mount `./serving/grafana/dashboards`).

### Expected Results
- Mở Grafana (`http://localhost:3000`) thấy dashboard **Bản đồ micromobility chung & Pin yếu**.
- Lọc được theo `operator`, `district`, `system_id`, `vehicle_type`.
- Trạm ảo và trạm thật cùng hiện trên 1 bản đồ; ô pin yếu hiện rõ trên Bản đồ pin yếu và bảng Top 20.

### Acceptance Criteria
- [ ] `multimodal_map.json` là JSON hợp lệ, có đủ 4 biến lọc (`operator`, `district`, `system_id`, `vehicle_type`).
- [ ] Mọi bảng `bigdata.*` trong JSON tồn tại trong `serving/clickhouse/init/*.sql`.
- [ ] `serving/tests/test_serving_units.py` pass 100%.
- [ ] *(Khi Grafana + ClickHouse chạy)*: mọi panel hiển thị không lỗi SQL.

### Testing Requirements
```bash
./venv/bin/python -c "import json; json.load(open('serving/grafana/dashboards/multimodal_map.json'))"
./venv/bin/python -m pytest serving/tests/test_serving_units.py -q
```

### Potential Risks
- Lưu ý trong `WHERE hasAny(mapKeys(l.vehicle_types_available), ...)`: khi Grafana chọn `All`, biến `${vehicle_type:singlequote}` mở rộng thành danh sách đầy đủ — cần kiểm tra panel không bị rỗng nếu trạm `lyft_nyc` có key là `'1'`, `'2'` trong khi Veo là `'scooter'`, `'electric_bike'`.
- Không sửa hoặc xóa `my-dashboard.json`, `batch_fusion.json`, `pipeline_monitoring.json`, `system_status.json`, `trang_thai.json`, `ml_forecast_clusters.json`.

### Completion Checklist
- [ ] Đã tạo `serving/grafana/dashboards/multimodal_map.json`.
- [ ] Đã xác nhận JSON hợp lệ và `test_serving_units.py` pass.
- [ ] *(Khi Docker chạy)*: đã kiểm tra hiển thị trực quan trên Grafana.
