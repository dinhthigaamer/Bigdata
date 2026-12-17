# Tầng Phục Vụ Dữ Liệu (Serving Layer — ClickHouse)

Serving Layer (`serving/`) sử dụng **ClickHouse 24.8** (cơ sở dữ liệu OLAP hướng cột — Column-Oriented Database) làm kho lưu trữ hợp nhất phục vụ truy vấn thời gian thực (đọc bởi Grafana), lưu lịch sử ngắn hạn, và dự phòng cấu trúc bảng cho Batch Layer & Machine Learning.

---

## 1. Cấu trúc Thư mục & Thành phần

| Đường dẫn | Vai trò |
| :--- | :--- |
| `serving/clickhouse/init/001_database.sql` | Tạo database `bigdata` (`CREATE DATABASE IF NOT EXISTS bigdata`). |
| `serving/clickhouse/init/010_realtime.sql` | DDL 6 bảng phục vụ Speed Layer: `dim_station`, `station_latest`, `station_status_rt`, `station_flow_rt`, `alerts_log`, `weather_latest`. |
| `serving/clickhouse/init/020_batch.sql` | DDL 2 bảng của Batch Layer: `station_flow_batch`, `batch_watermark` (ghi bởi `batch/gold_to_clickhouse.py`, BAT-T6). |
| `serving/clickhouse/init/030_ml.sql` | DDL 3 bảng dự kiến cho ML Layer: `forecast_rt`, `station_cluster_batch`, `model_metrics` *(chưa có module ML)*. |
| `serving/clickhouse/init/040_serving.sql` | Bảng và view của Serving: `station_district`, `v_dim_station`, `pipeline_metrics`, MV `station_flow_hourly_rt`, `v_batch_watermark`, Query fusion `v_station_flow_hourly(t_from, t_to)`. |
| `serving/libs/ch_writer/ch_writer.py` | Thư viện `ClickHouseWriter` & hàm `apply_ddl()` dùng `clickhouse-connect` (HTTP port `8123`), retry exponential backoff, buffer & Spark `foreach_batch` helper. |
| `serving/boostrap/load_dim_station.py` | Nạp `static_data/*.jsonl` vào `bigdata.dim_station` (batch 2.000 dòng) rồi gán quận cho mọi trạm vào `station_district` (dùng `district.py`). |
| `serving/monitoring/metrics_exporter.py` | Service `serving-metrics`: ghi Kafka offset/lag và chỉ số chu kỳ của Job A vào `pipeline_metrics` mỗi 15 giây. |
| `serving/benchmark/bench_queries.py` | Đo thời gian truy vấn dashboard trên dữ liệu giả lập (database `bigdata_bench`), kết quả ở `docs/serving_benchmark.md`. |
| `serving/boostrap/reset_db.py` | Công cụ CLI drop bảng/database và chạy lại DDL khi cần reset môi trường. |
| `serving/Dockerfile` | Build image cho container `serving-init` (tự động áp DDL và nạp `dim_station`). |
| `serving/tests/mock_bikeshare.py` | Công cụ mô phỏng sinh dữ liệu nhất quán cho cả 6 bảng realtime (`--from-dim` hoặc tạo mới) để kiểm thử Grafana dashboard. |

---

## 2. Thiết kế Schema & Lưu trữ trên ClickHouse (`bigdata.*`)

### 2.1. Nhóm bảng Realtime — Đã kết nối đầy đủ từ Speed Layer (`010_realtime.sql`)

| Bảng | Table Engine | Partition Key | `ORDER BY` (Sorting Key) | TTL / Compression | Người ghi hiện tại |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `dim_station` | `ReplacingMergeTree(updated_at)` | - | `(system_id, station_id)` | - | `serving-init` (`load_dim_station.py`), Speed `info_stream` (`ClickHouseSink.write_station_info`) |
| `station_latest` | `ReplacingMergeTree(event_ts)` | - | `(system_id, station_id)` | - | Speed `status_stream` (`ClickHouseSink.write_station_status_rt` khi `full_tables=True`) |
| `station_status_rt` | `ReplacingMergeTree(ingest_ts)` | `toYYYYMMDD(event_ts)` | `(system_id, station_id, event_ts)` | `TTL event_ts + 30 DAY DELETE`; `event_ts CODEC(DoubleDelta, ZSTD(1))` | Speed `status_stream` (`ClickHouseSink.write_station_status_rt`) |
| `station_flow_rt` | `ReplacingMergeTree(ingested_at)` | `toYYYYMMDD(window_start)` | `(system_id, station_id, window_start)` | `TTL window_start + 30 DAY DELETE` | Speed `status_stream` (`ClickHouseSink.write_deltas`, chỉ ghi dòng `is_rebalance == 0` & có `rent_delta > 0` hoặc `return_delta > 0`) |
| `alerts_log` | `MergeTree` | `toYYYYMM(ts)` | `(system_id, ts, station_id)` | `TTL ts + 90 DAY DELETE` | Speed `status_stream` (`ClickHouseSink.write_alerts`) |
| `weather_latest` | `ReplacingMergeTree(fetch_time)` | `toYYYYMM(time)` | `(location_id, data_type, time)` | - | Speed `weather_stream` (`ClickHouseSink.write_weather_latest`) |

### 2.2. Nhóm bảng Batch & ML (`020_batch.sql`, `030_ml.sql`)

| Bảng | Engine | Partition & `ORDER BY` | Trạng thái triển khai |
| :--- | :--- | :--- | :--- |
| `station_flow_batch` | `ReplacingMergeTree(computed_at)` | `PARTITION BY toYYYYMM(hour_ts)`, `ORDER BY (system_id, station_id, hour_ts)` | `batch/gold_to_clickhouse.py` (BAT-T6) qua `ClickHouseWriter.write_flow_batch()`. |
| `batch_watermark` | `ReplacingMergeTree(updated_at)` | `ORDER BY (job_name, system_id)` | `batch/gold_to_clickhouse.py` (BAT-T6): mốc T = giờ cuối đã tính + 1 giờ, theo từng `system_id`. |
| `forecast_rt` | `ReplacingMergeTree(forecast_ts)` | `PARTITION BY toYYYYMMDD(target_ts)`, `ORDER BY (system_id, station_id, target_ts, horizon_min, model_name)`, `TTL 7 DAY` | **Chưa có module ML**. |
| `station_cluster_batch` | `ReplacingMergeTree(computed_at)` | `ORDER BY (system_id, run_id, station_id)` | **Chưa có module ML**. |
| `model_metrics` | `MergeTree` | `ORDER BY (model_name, system_id, metric_name, evaluated_at)` | **Chưa có module ML**. |

### 2.3. Bảng và view của Serving (`040_serving.sql`)

| Đối tượng | Loại | Vai trò |
| :--- | :--- | :--- |
| `station_district` | `ReplacingMergeTree(updated_at)` | Quận của từng trạm (tách khỏi `dim_station` vì Speed cũng ghi `dim_station`). |
| `v_dim_station` | View | `dim_station FINAL` ghép quận, dùng cho dashboard. |
| `pipeline_metrics` | `MergeTree`, TTL 30 ngày | Chỉ số giám sát: Kafka offset/lag, chỉ số chu kỳ Job A, kết quả đo truy vấn. |
| `station_flow_hourly_rt` + `mv_station_flow_hourly_rt` | `AggregatingMergeTree` + MV | Gộp `station_flow_rt` theo giờ khi insert (nhanh hơn 23 lần cho biểu đồ 7 ngày). |
| `v_batch_watermark` | View | Mốc T mới nhất theo từng hệ thống. |
| `v_station_flow_hourly(t_from, t_to)` | View có tham số | Query fusion: Batch view trước mốc T, Real-time view từ mốc T. |

---

## 3. Kỹ thuật Tối ưu & Cơ chế Ghi Dữ liệu

### 3.1. Cơ chế `ReplacingMergeTree` và Khử trùng lặp lúc đọc
- Trong ClickHouse, `ReplacingMergeTree(version_col)` chỉ thực hiện gộp (deduplicate) các bản ghi có cùng `ORDER BY` key **bất đồng bộ ở nền (background merges)** chứ không gộp ngay tại thời điểm `INSERT`. Do đó, nếu có hai bản ghi cùng `(system_id, station_id)` chưa kịp merge:
  - Truy vấn chuẩn phải thêm **`FINAL`** (ví dụ: `SELECT ... FROM bigdata.station_latest FINAL`, được dùng trong `system_status.json` và `mock_bikeshare.py`).
  - Hoặc dùng hàm tổng hợp **`argMax(col, version_col)`** kèm `GROUP BY (system_id, station_id)` (ví dụ: `argMax(num_bikes_available, event_ts)` trong `my-dashboard.json`), thường cho hiệu năng tốt hơn `FINAL` trên bảng lớn vì tận dụng xử lý song song theo từng part.
- Thiết kế này giúp hệ thống **Idempotent**: nếu Spark Streaming gửi lại cùng một bản ghi khi replay hoặc recovery, ClickHouse sẽ tự giữ lại bản có cột version (`event_ts`, `ingest_ts`, `updated_at`, `fetch_time`) mới nhất.

### 3.2. Tối ưu Lưu trữ & Kiểu dữ liệu
- **`LowCardinality(String)`**: Áp dụng cho các cột có ít giá trị phân biệt (`system_id`, `source_version`, `alert_type`, `severity`, `location_id`, `source`), dùng dictionary encoding giúp giảm đáng kể RAM và tăng tốc phép lọc `WHERE` / `GROUP BY`.
- **Nén chuyên biệt (`CODEC(DoubleDelta, ZSTD(1))`)**: Áp dụng cho cột `event_ts` trong `station_status_rt` — mã hóa sai phân bậc hai rất hiệu quả cho chuỗi timestamp tăng đều.
- **Partition Pruning & TTL**: Dữ liệu tần suất cao (`station_status_rt`, `station_flow_rt`) phân vùng theo ngày (`toYYYYMMDD`) và tự động xóa sau 30 ngày (`TTL ... DELETE`), còn `alerts_log` phân vùng theo tháng (`toYYYYMM`) giữ 90 ngày.
- **`Map(String, UInt16)`**: Lưu trực tiếp `vehicle_types_available` (ví dụ `{'1': 9, '2': 10}`) mà không cần tách bảng con.

### 3.3. So sánh Hai lớp Writer trong Codebase
1. **`serving/libs/ch_writer/ch_writer.py` (`ClickHouseWriter`)**:
   - Dùng cho `serving-init`, `load_dim_station.py`, `mock_bikeshare.py` và thiết kế làm thư viện chung.
   - Đọc `DESCRIBE TABLE` để cache danh sách cột, kiểm tra cột lạ, hỗ trợ buffer (`buffer_size=5000`, `flush_interval_s=5.0`), và retry 5 lần.
   - *Lưu ý*: Chưa có `threading.Lock()`, nên không an toàn nếu chia sẻ một instance giữa nhiều thread song song.
2. **`speed/lib/sinks.py` (`ClickHouseSink`)**:
   - Viết riêng cho Speed Layer vì `job_a_console.py` chạy **3 thread `foreachBatch` đồng thời** (`status`, `info`, `weather`).
   - Sử dụng `self._lock = threading.Lock()` bọc toàn bộ `_run_with_retry()` (tối đa 5 lần, backoff `1s, 2s, 4s...`).
   - Tự động gọi `ensure_tables()` khi khởi động (`serving/clickhouse/init/*.sql`) và hỗ trợ thay thế tên DB nếu `database != "bigdata"`.
   - Áp đặt chặt kiểu dữ liệu (`_uint16`, `_uint8_bool`, `_req_dt`) và sinh `alert_id` xác định bằng `uuid.uuid5(uuid.NAMESPACE_DNS, f"{r.alert_id}:{r.is_active}:{r.updated_at}")`.
   - Ở `write_deltas()`: tự động tính `window_start = event_ts - gap_seconds`, `window_end = event_ts`, `bikes_in = return_delta`, `bikes_out = rent_delta`, `net_flow = return_delta - rent_delta`, `avg_bikes = (bikes_before + bikes_after) / 2.0`.

---

## 4. Quy trình Khởi tạo Tự động (`serving-init`)

```mermaid
sequenceDiagram
    participant CH as clickhouse (24.8)
    participant INIT as serving-init
    participant FILE as out/gbfs.station_information.citi-bike-nyc.jsonl
    participant SPK as spark-speed
    participant GRAF as grafana (11.2.0)

    Note over CH: Mount ./serving/clickhouse/init<br/>vào /docker-entrypoint-initdb.d
    CH-->>INIT: Healthy (HTTP :8123/ping OK)
    INIT->>CH: python -m serving.libs.ch_writer.ch_writer serving/clickhouse/init<br/>(Áp DDL idempotent CREATE IF NOT EXISTS)
    INIT->>FILE: Đọc JSONL & parse_envelope()
    INIT->>CH: load_dim_station.py -> write_dim_station (batch 2000)
    Note over INIT: Exit 0 (Exited)
    INIT-->>SPK: Trigger khởi chạy Spark Speed Layer
    INIT-->>GRAF: Trigger khởi chạy Grafana
```
