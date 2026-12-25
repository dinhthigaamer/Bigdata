### Task ID and Name
**EXT-12 (`SRV-E3`) — Dashboard Grafana so sánh vùng/hãng, demo nhịp giờ & thời tiết, và kiểm thử nghiệm thu cuối**

### Objective
Tạo dashboard Grafana `serving/grafana/dashboards/region_operator_comparison.json` phục vụ: (1) **So sánh vùng Veo Bronx vs Veo Queens** (bắt buộc), (2) **So sánh hãng Lime vs Veo trong cùng ô H3** (khi Lime chạy được), và (3) **Nhịp theo giờ & thời tiết đã chuẩn hóa theo quy mô đội xe** (demo); sau đó chạy toàn bộ kiểm thử nghiệm thu cuối cùng.

### Prerequisites
- `EXT-10` đã hoàn thành (`v_station_flow_hourly` có `operator`, `h3_cell`, `is_virtual`).
- `EXT-11` đã hoàn thành (`multimodal_map.json`).

### Files to Modify
- `serving/tests/test_serving_units.py` (nếu cần thêm test kiểm tra dashboard mới)

### Files to Create
- `serving/grafana/dashboards/region_operator_comparison.json`

### Implementation Steps
1. Tạo `serving/grafana/dashboards/region_operator_comparison.json` (datasource UID `clickhouse-ds`, `uid: "region-operator-compare"`, `title: "So sánh vùng, hãng và nhịp theo giờ"`):
   - **Nhóm 1 — So sánh vùng: Veo Bronx (`veo-nyc`) vs Veo Queens (`veo-nyq`)** *(Bắt buộc)*:
     1. **Số xe khả dụng theo thời gian** (`timeseries` từ `bigdata.station_status_rt`):
        ```sql
        SELECT
            $__timeInterval(event_ts) AS time,
            system_id,
            sum(num_bikes_available) AS bikes
        FROM (
            SELECT
                toStartOfInterval(event_ts, INTERVAL 5 minute) AS bucket,
                system_id,
                station_id,
                argMax(num_bikes_available, event_ts) AS num_bikes_available,
                max(event_ts) AS event_ts
            FROM bigdata.station_status_rt
            WHERE $__timeFilter(event_ts) AND system_id IN ('veo-nyc', 'veo-nyq')
            GROUP BY bucket, system_id, station_id
        )
        GROUP BY time, system_id
        ORDER BY time
        ```
     2. **Mức biến động theo giờ** (`timeseries` từ `bigdata.v_station_flow_hourly`):
        ```sql
        SELECT
            f.hour_ts AS time,
            d.district AS region,
            sum(f.bikes_in + f.bikes_out) AS total_activity,
            sum(abs(f.net_flow)) AS abs_net_flow
        FROM bigdata.v_station_flow_hourly(t_from = $__fromTime, t_to = $__toTime) AS f
        INNER JOIN bigdata.v_dim_station AS d USING (system_id, station_id)
        WHERE f.system_id IN ('veo-nyc', 'veo-nyq')
        GROUP BY time, region
        ORDER BY time
        ```
     3. **Số ô H3 trống theo giờ** (`timeseries` từ `bigdata.station_status_rt`):
        ```sql
        SELECT
            toStartOfHour(event_ts) AS time,
            system_id,
            uniqExactIf(station_id, num_bikes_available = 0) AS empty_cells
        FROM bigdata.station_status_rt
        WHERE $__timeFilter(event_ts) AND system_id IN ('veo-nyc', 'veo-nyq')
        GROUP BY time, system_id
        ORDER BY time
        ```
   - **Nhóm 2 — So sánh hãng trong cùng ô H3: Lime vs Veo** *(Hoạt động khi `ENABLE_LIME=true`)*:
     4. **Tỷ trọng xe theo hãng trong các ô chồng lấn** (`barchart` hoặc `table`):
        ```sql
        SELECT
            d.h3_cell AS h3_cell,
            d.district AS district,
            sumIf(l.num_bikes_available, d.operator = 'veo') AS veo_bikes,
            sumIf(l.num_bikes_available, d.operator = 'lime') AS lime_bikes,
            round(100.0 * sumIf(l.num_bikes_available, d.operator = 'lime') / greatest(sum(l.num_bikes_available), 1), 1) AS lime_share_pct
        FROM bigdata.station_latest FINAL AS l
        INNER JOIN bigdata.v_dim_station AS d USING (system_id, station_id)
        WHERE l.is_virtual = 1 AND d.h3_cell IS NOT NULL AND d.h3_cell != ''
          AND d.operator IN ('veo', 'lime')
        GROUP BY d.h3_cell, d.district
        HAVING veo_bikes > 0 OR lime_bikes > 0
        ORDER BY (veo_bikes + lime_bikes) DESC
        LIMIT 30
        ```
     5. **Ô H3 mà cả Lime và Veo đều hết xe** (`table`):
        ```sql
        SELECT
            d.h3_cell AS h3_cell,
            d.district AS district,
            sumIf(l.num_bikes_available, d.operator = 'veo') AS veo_bikes,
            sumIf(l.num_bikes_available, d.operator = 'lime') AS lime_bikes,
            max(l.event_ts) AS last_event_ts
        FROM bigdata.station_latest FINAL AS l
        INNER JOIN bigdata.v_dim_station AS d USING (system_id, station_id)
        WHERE l.is_virtual = 1 AND d.h3_cell IS NOT NULL AND d.h3_cell != ''
          AND d.operator IN ('veo', 'lime')
        GROUP BY d.h3_cell, d.district
        HAVING uniqExact(d.operator) >= 2 AND veo_bikes = 0 AND lime_bikes = 0
        ORDER BY last_event_ts DESC
        ```
   - **Nhóm 3 — Nhịp theo giờ & thời tiết (Chỉ demo)** *(Citi Bike vs xe không trạm, chuẩn hóa theo quy mô đội xe)*:
     6. `timeseries` tính `sum(bikes_in + bikes_out) / greatest(avg_fleet, 1)` theo giờ New York (`America/New_York`) kết hợp `temperature_2m` / `precipitation` từ `bigdata.weather_latest FINAL` (`location_id = 'nyc'`, `data_type = 'observed'`).
     - Thêm ghi chú rõ trong description panel: *"Minh họa khả năng của pipeline — dữ liệu chỉ khoảng 3 ngày mùa đông dịp Giáng sinh, không phải kết luận về nhu cầu đi lại."*
2. Kiểm tra JSON hợp lệ và chạy toàn bộ test suite (`05_testing_specification.md`).
3. *(Khi hệ thống chạy live)*: kiểm tra 5 tiêu chí hoàn thành toàn đợt mở rộng trong `00_overview.md` Mục 6 và đo:
   - Tải `ING-T7` ở 3 mức: `100`, `1.000`, `5.000 msg/s`.
   - Độ trễ đầu cuối Speed `SPD-T7` từ `pipeline_metrics`.
   - Benchmark truy vấn chính `serving/benchmark/bench_queries.py`.

### Interface Contracts
- Nguồn dữ liệu: `bigdata.station_status_rt`, `bigdata.station_latest`, `bigdata.v_station_flow_hourly`, `bigdata.v_dim_station`, `bigdata.weather_latest`.
- Datasource UID: `clickhouse-ds`.

### Expected Results
- Panel so sánh Veo Bronx vs Veo Queens hiển thị đầy đủ 3 chỉ số (số xe, biến động giờ, ô trống).
- Panel so sánh Lime vs Veo tự động có dữ liệu khi `ENABLE_LIME=true` (và hiển thị "No data" sạch sẽ, không lỗi SQL, khi `ENABLE_LIME=false`).

### Acceptance Criteria
- [ ] `region_operator_comparison.json` là JSON hợp lệ và chỉ tham chiếu bảng có trong `serving/clickhouse/init/*.sql`.
- [ ] Đủ 3 panel bắt buộc cho Veo Bronx vs Veo Queens.
- [ ] Đủ 2 panel có điều kiện cho Lime vs Veo và 1 panel demo thời tiết (có chú thích giới hạn dữ liệu).
- [ ] Toàn bộ unit test (`pytest` + `unittest`) pass 100%.

### Testing Requirements
```bash
./venv/bin/python -c "import json; json.load(open('serving/grafana/dashboards/region_operator_comparison.json'))"
./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q
./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v
```

### Potential Risks
- Lưu ý trong `sum(num_bikes_available)` cho Veo: nếu không gom `argMax(..., event_ts)` theo `(bucket, station_id)` trước khi `sum()`, các trạm gửi nhiều lần trong 1 bucket 5 phút sẽ bị cộng trùng → **giữ đúng subquery 2 tầng** như SQL ở trên.
- Nếu Lime chưa bật, hai panel so sánh hãng sẽ không có dữ liệu — điều này là **bình thường** (không coi là lỗi).

### Completion Checklist
- [ ] Đã tạo `serving/grafana/dashboards/region_operator_comparison.json`.
- [ ] Toàn bộ unit tests pass.
- [ ] *(Khi Docker chạy)*: đã kiểm tra hiển thị trên Grafana, đo 3 mức tải + latency + uptime 24h.
- [ ] Đã xác nhận 5 tiêu chí hoàn thành trong `00_overview.md` Mục 6.
