# 05 — Đặc tả kiểm thử và xác minh (Testing & Validation)

## 1. Môi trường kiểm thử hiện có

Đã xác minh trên máy hiện tại:
- Interpreter có đầy đủ phụ thuộc (trừ `h3`, cần cài ở `EXT-01`): **`./venv/bin/python`**
- Framework kiểm thử hiện có: **`pytest`** (`ingestion/tests/`, `serving/tests/`) và **`unittest`** (`batch/tests/`).
- Kết quả baseline trước khi mở rộng:
  - `./venv/bin/python -m pytest ingestion/tests/test_polling.py serving/tests/test_serving_units.py -q` → **25 passed**
  - `./venv/bin/python -m unittest batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` → **6 passed**

---

## 2. Chiến lược kiểm thử theo tầng

### 2.1 Unit Tests (bắt buộc cho mọi task, chạy không cần Docker)

| Test ID | File test | Mục tiêu | Input & Điều kiện | Kỳ vọng / Pass condition |
| :--- | :--- | :--- | :--- | :--- |
| UT-01 | `ingestion/tests/test_virtual_station_common.py` *(mới)* | Test `common/virtual_station.py` | Tọa độ depot `(40.9056, -73.8346)`, tọa độ cách 99m/101m, `range=0`, `range=4999`, `range=5000`, `range=None`, `veo-nyc`, `veo-nyq`, `lime_new_york` lat `40.79`/`40.789` | `is_in_depot` đúng ranh giới 100 m; `is_vehicle_available` lọc đúng; `is_low_battery_range` trả `True` chỉ khi `0 < range < 5000`; `resolve_virtual_station_district` đúng từng trường hợp. |
| UT-02 | `ingestion/tests/test_virtual_station_common.py` *(mới)* | Test `FreeBikeStatusEnvelope` & `StationStatus` | Serialize + `parse_envelope()` mẫu Veo JSON thật có `rental_uris`, thiếu `last_reported` | `env.key() == "veo-nyc:<vehicle_id>"` (không chứa `None`); `parse_envelope` trả đúng `FreeBikeStatusEnvelope`; `"rental_uris" not in env.payload.extra`; `last_reported == feed_last_updated`; `StationStatus` chấp nhận `num_docks_available=None`. |
| UT-03 | `ingestion/tests/test_polling.py` *(mở rộng)* | Test `EXT-02` & `EXT-03` | Mock `gbfs.json` Veo với `ttl=0`, mock `vehicle_types`, mock `bird-new-york` bị loại | `run_feed_task` trả `wait >= 60` dù `ttl=0`; `vehicle_type` được map từ `vehicle_types`; `bird-new-york` không có trong `get_enabled_systems()`; `COVERAGE_TRACKER.update_vehicles` xuất đúng JSON. |
| UT-04 | `batch/tests/test_batch_pipeline.py` *(cập nhật)* | Test `EXT-04` (Job C) | File `vehicle.status.veo-nyc.jsonl` + `station.status.lyft_nyc.jsonl` + `raw.http_response.*.jsonl` | `vehicle.status` được ghi vào dataset `vehicle_status`; `raw.http_response` và `dlq` vẫn bị bỏ qua. |
| UT-05 | `speed/tests/test_virtual_station_aggregator.py` *(mới)* | Test `EXT-06` (H3 Aggregator) | Chuỗi 4 snapshot: (1) bình thường có xe depot + disabled + reserved + range=0 + low_battery; (2) 1 ô trống đi; (3) snapshot sụt còn 20% số xe; (4) restart từ state JSON | (1) Loại xe depot, chỉ đếm xe khả dụng, đúng `h3_cell`, `station_id=<sys>:<h3_cell>`, `num_docks_available is None`, đúng `low_battery_count`/`ratio`; (2) phát đúng 1 bản ghi `bikes=0` cho ô vừa trống và không lặp lại ở snapshot kế; (3) Anomaly Guard abort, không phát false-zero; (4) sau reload JSON giữ nguyên `prev_active_cells` & `emitted_info_cells`. |
| UT-06 | `speed/tests/test_job_a_virtual.py` *(mới)* | Test `EXT-07` (Job A) | Micro-batch gồm 1 trạm ảo baseline 5 xe (về 0 liên tục 3 chu kỳ), 1 trạm ảo baseline 12 xe (về 0 liên tục 3 chu kỳ), 1 trạm thật `lyft_nyc` | `num_docks_available` giữ `None` với trạm ảo; KHÔNG phát alert `FULL` cho trạm ảo; trạm ảo baseline 5 xe KHÔNG ghi `alerts_log`; trạm ảo baseline 12 xe CÓ ghi `EMPTY`; trạm thật `lyft_nyc` vẫn hoạt động bình thường. |
| UT-07 | `batch/tests/test_silver_to_gold.py` *(mở rộng)* | Test `EXT-08` (Silver/Gold) | DataFrame `station_status` trộn trạm thật + trạm ảo (`num_docks_available=None`, `capacity=None`, `low_battery_count=3`) | `zero_dock_minutes == 0.0` cho trạm ảo; `is_virtual`, `operator`, `h3_cell`, `avg_low_battery_count`, `avg_low_battery_ratio` đúng; `--skip-profile` không ghi `station_profile_24h`. |
| UT-08 | `batch/tests/test_bat_t6.py` *(mở rộng)* | Test `EXT-09` (`gold_to_clickhouse`) | Gold `station_hourly` có `lyft_nyc` và `veo-nyc` | Mapping đúng cột mở rộng sang `station_flow_batch`; `batch_watermark` tạo mốc T riêng cho `lyft_nyc` và `veo-nyc`. |
| UT-09 | `serving/tests/test_serving_units.py` *(mở rộng)* | Test `EXT-05`, `EXT-10`, `EXT-11`, `EXT-12` | DDL SQL, `district.py`, `rules.yaml`, `dashboards/*.json` | `resolve_district(..., system_id="veo-nyc") == ("Bronx", "system_id")`; `veo-nyq` → `Queens`; Lime không prefix lat `40.79` → `Bronx`, `40.789` → `Queens`; mọi bảng/cột trong `dashboards/*.json` tồn tại trong DDL; không có dấu `;` trong dòng comment SQL; `rules.yaml` Rule A & C có điều kiện `system_id = 'lyft_nyc'`. |

---

### 2.2 Component & Integration Tests (cần dữ liệu mẫu trong `out/` hoặc `data/raw/`)

| Test ID | Mục tiêu | Cách thực thi | Kết quả mong đợi |
| :--- | :--- | :--- | :--- |
| IT-01 | Replay offline file thật Veo Bronx (`out/raw.http_response.veo-nyc.jsonl`) qua poller normalize + H3 Aggregator | Chạy script test `EXT-06` đọc trực tiếp snapshot thật `veo-nyc` | Loại đúng 38 xe depot (trên bản `data/raw/raw.http_response.veo-nyc.jsonl`), tạo > 0 trạm ảo `veo-nyc:<h3_cell>`, 0 bản ghi có `rental_uris`, 0 bản ghi có `num_docks_available == 0`. |
| IT-02 | Pipeline Kafka → Job C → Bronze Parquet (cần Docker `kafka`) | Bật `kafka`, `kafka-init`; chạy `polling.py --sink kafka --once` và `kafka_to_bronze.py` | Topic `vehicle.status` có > 0 message key `veo-nyc:<id>`; Bronze có file `bronze/vehicle_status/year=.../part-*.parquet`. |
| IT-03 | Aggregator → `station.status` / `station.info` → Job A → ClickHouse | Bật full stack; chạy `virtual_station_aggregator` + `spark-speed` | `SELECT system_id, is_virtual, count(), countIf(num_docks_available IS NULL) FROM bigdata.station_latest FINAL GROUP BY system_id, is_virtual` trả cả `lyft_nyc` (`is_virtual=0`, docks non-null) và `veo-nyc`/`veo-nyq` (`is_virtual=1`, 100% docks `NULL`). |
| IT-04 | Batch Silver → Gold → ClickHouse → Query Fusion | Chạy `bronze_to_silver`, `silver_to_gold --skip-profile`, `gold_to_clickhouse` | `bigdata.batch_watermark` có mốc T riêng cho `lyft_nyc`, `veo-nyc`, `veo-nyq`; `v_station_flow_hourly` trả cả `source='batch'` và `source='realtime'`. |

---

### 2.3 Đối soát tay Query Fusion (Tiêu chí bắt buộc PDF mục 10)

Chọn **1 trạm thật** (`lyft_nyc`, ví dụ 1 trạm Manhattan đông xe) và **1 trạm ảo** (`veo-nyc:<h3_cell>`, ví dụ ô có ≥ 10 xe):

```sql
-- 1. Kiểm tra mốc T của từng hệ thống
SELECT * FROM bigdata.v_batch_watermark ORDER BY system_id;

-- 2. Kiểm tra Batch view trước mốc T
SELECT system_id, station_id, sum(bikes_in) AS b_in, sum(bikes_out) AS b_out
FROM bigdata.station_flow_batch FINAL
WHERE (system_id, station_id) IN (('lyft_nyc', '<REAL_STATION_ID>'), ('veo-nyc', '<VIRTUAL_STATION_ID>'))
  AND hour_ts < (SELECT watermark_ts FROM bigdata.v_batch_watermark WHERE system_id = station_flow_batch.system_id)
GROUP BY system_id, station_id;

-- 3. Kiểm tra Real-time view từ mốc T trở đi
SELECT system_id, station_id, sum(bikes_in) AS rt_in, sum(bikes_out) AS rt_out
FROM bigdata.station_flow_rt FINAL
WHERE (system_id, station_id) IN (('lyft_nyc', '<REAL_STATION_ID>'), ('veo-nyc', '<VIRTUAL_STATION_ID>'))
  AND toStartOfHour(toDateTime(window_end, 'UTC')) >= (SELECT watermark_ts FROM bigdata.v_batch_watermark WHERE system_id = station_flow_rt.system_id)
GROUP BY system_id, station_id;

-- 4. So sánh với v_station_flow_hourly
SELECT system_id, station_id, source, sum(bikes_in) AS f_in, sum(bikes_out) AS f_out
FROM bigdata.v_station_flow_hourly(t_from = '<START_UTC>', t_to = '<END_UTC>')
WHERE (system_id, station_id) IN (('lyft_nyc', '<REAL_STATION_ID>'), ('veo-nyc', '<VIRTUAL_STATION_ID>'))
GROUP BY system_id, station_id, source
ORDER BY system_id, source;
```
**Pass condition**: `b_in == f_in(batch)`, `b_out == f_out(batch)`, `rt_in == f_in(realtime)`, `rt_out == f_out(realtime)` cho **cả trạm thật lẫn trạm ảo**, và không có dòng nào trùng giờ giữa `'batch'` và `'realtime'`.

---

### 2.4 Failure Handling Tests

| Kịch bản | Cách giả lập | Kỳ vọng |
| :--- | :--- | :--- |
| Feed trả về rỗng / sụt đột biến | Đưa 3 snapshot 1.000 xe, sau đó 1 snapshot 200 xe vào Aggregator | Log cảnh báo Anomaly Guard; **0** bản ghi trạm ảo được phát ở chu kỳ lỗi; `prev_active_cells` giữ nguyên. |
| Aggregator restart giữa chừng | Stop container, gửi snapshot mới, start lại | Load đúng `virtual_station_state.json`; không mất ô đã biết (không spam lại `station.info` thừa), phát đúng ô 0 xe khi ô biến mất. |
| API trả HTTP 429 | Mock `Retry-After: 60` (đã có test trong `test_polling.py`) | Poller ngủ đúng `60s`, không xóa URL. |
| ClickHouse không có alert cho trạm ảo < 10 xe | Đẩy trạm ảo 3 xe về 0 xe liên tục 5 chu kỳ | `alerts_log` không có dòng `EMPTY` cho ô đó; Telegram không nhận bất kỳ alert nào của `veo-nyc`/`veo-nyq`/`lime_new_york`. |

---

### 2.5 Performance Validation (cắt giảm theo PDF mục 8)

1. **`ING-T7` (3 mức tải)**: Dùng `gbfs_simulator/load_test.py` đo throughput & Kafka lag ở **`100`**, **`1.000`**, **`5.000 msg/s`**.
2. **`SPD-T7` (chỉ đo, không tinh chỉnh)**: Đọc cột `e2e_latency_p50_ms`, `e2e_latency_p95_ms`, `e2e_latency_max_ms` từ `bigdata.pipeline_metrics` (`source='speed'`) hoặc `speed/logs/metrics_log.jsonl`.
3. **`SRV-T7` (chỉ đo vài truy vấn chính)**: Chạy `serving/benchmark/bench_queries.py` cho: bản đồ chung, bản đồ pin yếu, `v_station_flow_hourly`, panel so sánh Bronx vs Queens.

---

### 2.6 Lệnh chạy kiểm thử tổng hợp

```bash
# Unit tests (không cần Docker)
./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q
./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v

# Áp migration ClickHouse (khi stack Docker đang chạy với volume cũ)
./venv/bin/python -m serving.libs.ch_writer.ch_writer serving/clickhouse/migrations

# Kiểm tra Grafana & Alerting
curl -s http://localhost:3000/api/health
```
