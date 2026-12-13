# Quy Trình Xử Lý Theo Lô (Batch Processing Workflow)

Batch Layer (`batch/`) triển khai kiến trúc **Medallion Architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)** nhằm lưu trữ dữ liệu lịch sử bất biến, làm sạch, khử trùng lặp, cách ly dữ liệu lỗi (Quarantine) và đánh giá chất lượng dữ liệu (Data Quality) hằng ngày dưới sự điều phối của **Apache Airflow**.

---

## 1. Cấu trúc Thư mục & Thành phần của `batch/`

| File | Trách nhiệm chính |
| :--- | :--- |
| `batch/config.py` | Trung tâm cấu hình: `S3Config`, `StorageLayout`, `KafkaConfig`, `BatchConfig`, `TOPIC_TO_DATASET`, `SYSTEM_TO_LOCATION`, phiên bản ghim (`PINNED_VERSIONS`: Spark 3.5.1, Hadoop 3.3.4, SeaweedFS 3.71, Airflow 2.9.2), và ngưỡng nghiệp vụ (`TRUCK_DELTA_THRESHOLD=8`, `OFFLINE_STATION_MINUTES=5`, `WEATHER_SLOTS_PER_DAY=96`). |
| `batch/storage.py` | Lớp trừu tượng lưu trữ hỗ trợ chuyển đổi linh hoạt giữa `local` (`pafs.LocalFileSystem`) và `s3a` (`pafs.S3FileSystem` tới SeaweedFS `http://localhost:8333`), cùng hàm `build_spark_session()` và `verify_storage()`. |
| `batch/kafka_to_bronze.py` | **Job C**: Đọc envelope từ Kafka hoặc file `out/*.jsonl`, giữ nguyên `raw_envelope` ghi xuống **Bronze Parquet** phân vùng theo giờ (`year=YYYY/month=MM/day=DD/hour=HH/`). |
| `batch/bronze_to_silver.py` | Parse `raw_envelope` qua `common.envelope.parse_envelope()`, chuẩn hóa `event_date` UTC, tách bản ghi lỗi sang `silver/quarantine/`, khử trùng lặp ghi **Silver Parquet** (`date=YYYY-MM-DD/data.parquet`). |
| `batch/data_quality.py` | Đọc Bronze + Silver + Quarantine theo ngày, kiểm tra tỷ lệ hợp lệ schema, trùng lặp, độ phủ trạm (`_compute_station_gaps`), độ phủ thời tiết (`_compute_weather_gaps`), xuất **Gold DQ Report** (`report.json` + `summary.parquet`). |
| `batch/dags/daily_batch_dag.py` | DAG Airflow `gbfs_daily_batch_pipeline` lập lịch chạy hằng ngày lúc `00:15 UTC`. |
| `batch/docker-compose.yml` & `batch/s3.json` | Stack Docker riêng cho Batch: SeaweedFS 3.71 (`seaweedfs` + `seaweedfs-init`), Spark 3.5.1 (`spark-master`, `spark-worker`), Airflow 2.9.2 (`airflow`). |
| `batch/tests/test_batch_pipeline.py` | Bộ kiểm thử đơn vị & tích hợp (`unittest`) cho `kafka_to_bronze`, `bronze_to_silver`, `data_quality` và compile/sensor của DAG Airflow. |

> **Thực tế triển khai Engine xử lý:** Mặc dù `batch/storage.py` có hàm `build_spark_session()` và `batch/docker-compose.yml` có container `spark-master` / `spark-worker`, toàn bộ 3 job hiện tại (`kafka_to_bronze.py`, `bronze_to_silver.py`, `data_quality.py`) được viết và chạy hoàn toàn bằng **PyArrow (`pyarrow.parquet`, `pyarrow.fs`) + Pandas** (theo `batch/requirements.txt`). Điều này giúp triển khai nhẹ và test nhanh cục bộ, nhưng khi dữ liệu phình to vượt RAM một máy (single-node), cần chuyển bước `bronze_to_silver` và bước tổng hợp Gold sang PySpark chạy phân tán trên cụm Spark đã dựng sẵn.

---

## 2. Thiết kế Storage & Medallion Layout (`batch/storage.py`)

Hàm `resolve_pyarrow_fs_and_path(cfg, layer, *subpaths)` ánh xạ 4 tầng (`bronze`, `silver`, `gold`, `checkpoints`) sang:
- Khi `STORAGE_BACKEND=local`: đường dẫn cục bộ dưới `./data/<layer>/...` qua `pafs.LocalFileSystem()`.
- Khi `STORAGE_BACKEND=s3a`: S3 bucket `<layer>/<subpaths>` trên **SeaweedFS 3.71** (`S3_ENDPOINT`, mặc định `http://localhost:8333`) qua `pafs.S3FileSystem`.

Cấu trúc phân vùng dữ liệu trên đĩa / S3:
```text
data/
├── bronze/
│   ├── station_status/year=YYYY/month=MM/day=DD/hour=HH/part-<ts>-<uuid6>.parquet
│   ├── station_information/year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet
│   └── weather/year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet
├── silver/
│   ├── station_status/date=YYYY-MM-DD/data.parquet
│   ├── station_information/date=YYYY-MM-DD/data.parquet
│   ├── weather/date=YYYY-MM-DD/data.parquet
│   └── quarantine/<dataset>/date=YYYY-MM-DD/quarantine.parquet
└── gold/
    ├── dq_reports/date=YYYY-MM-DD/{report.json, summary.parquet}
    ├── station_hourly/         # Đã tạo thư mục sẵn (chưa có job ghi)
    └── station_profile_24h/    # Đã tạo thư mục sẵn (chưa có job ghi)
```

---

## 3. Chi tiết từng Giai đoạn trong Pipeline

### 3.1. Giai đoạn 1: Kafka / JSONL $\rightarrow$ Bronze (`batch/kafka_to_bronze.py`)
- **Đầu vào**:
  - Chế độ `--file`: đọc các file JSONL theo glob (bỏ qua file bắt đầu bằng `ingestion.dlq`).
  - Chế độ `--kafka`: `confluent_kafka.Consumer` thuộc `group.id = "gbfs-batch-bronze-writer"`, `auto.offset.reset = "earliest"`, `enable.auto.commit = False`, lắng nghe 3 topic `ALL_TOPICS = ("station.status", "station.info", "weather")`.
- **Biến đổi (`_extract_record()`)**:
  - Parse sơ bộ JSON chỉ để đọc `record_type`, `schema_version`, `system_id`, `fetched_at` phục vụ chia phân vùng `year/month/day/hour` theo `fetched_at` (fallback về `now(UTC)`).
  - Nếu `record_type == "dlq"`, trả về `None` (tự động bỏ qua bản ghi DLQ).
  - **Không sửa đổi và không ép validate payload**: giữ nguyên chuỗi JSON gốc trong cột `raw_envelope` (schema `BRONZE_SCHEMA` gồm 8 cột: `topic`, `message_key`, `raw_envelope`, `schema_version`, `record_type`, `system_id`, `fetched_at`, `bronze_ingest_ts`).
- **Ghi & Commit (`flush_to_bronze()`, `read_kafka()`)**:
  - Đệm trong `buffers` cho tới khi đạt `>= 2000` bản ghi hoặc quá `flush_sec = 60` giây.
  - Ghi từng partition dưới dạng file Parquet nén **Snappy** với tên ngẫu nhiên `part-<YYYYMMDDTHHMMSSZ>-<hex6>.parquet` (append-only, không ghi đè file cũ).
  - Sau khi ghi tất cả bucket thành công, gọi `c.commit(asynchronous=False)` (đồng bộ) để đảm bảo **At-Least-Once**.

### 3.2. Giai đoạn 2: Bronze $\rightarrow$ Silver & Quarantine (`batch/bronze_to_silver.py`)
- **Hàm chính**: `process_dataset(cfg, dataset, target_date=None)`.
- **Đọc & Parse (`_parse_to_silver_row()`)**:
  - Liệt kê toàn bộ file `.parquet` trong tầng Bronze của `<dataset>` (lưu ý: nếu không truyền `--date` hoặc có dữ liệu trễ xuyên ngày ở Bronze, code quét toàn bộ file Bronze rồi mới lọc `clean["event_date"] == target_date`).
  - Gọi `common.envelope.parse_envelope(raw_envelope)` để kiểm định chặt chẽ Pydantic schema và `schema_version`:
    - Với `station_status`: kiểm tra bắt buộc `p.last_reported is not None` (nếu `None` ném `ValueError("missing_last_reported")`), bỏ qua `extra` và `vehicle_types_available`, gắn `fetched_at` và `event_date = last_reported (UTC) %Y-%m-%d`.
    - Với `station_information`: bỏ qua `extra`, `event_date = updated_at (UTC) %Y-%m-%d`.
    - Với `weather`: giữ toàn bộ `WeatherMessage` (kể cả `observed` và `forecast`), `event_date = time (UTC) %Y-%m-%d`.
- **Cách ly dữ liệu lỗi (Quarantine Pattern)**:
  - Mọi ngoại lệ (JSON hỏng, sai `schema_version`, `record_type` không khớp, `ValidationError`, `missing_last_reported`) được bắt lại, trích lý do (tối đa 120 ký tự), và ghi vào `silver/quarantine/<dataset>/date=YYYY-MM-DD/quarantine.parquet` (gồm `dataset`, `error_reason`, `raw_envelope`, `message_key`, `source_file`, `quarantined_at`, `event_date`).
- **Khử trùng lặp (Deduplication) & Idempotency**:
  - Sử dụng bảng khóa `DEDUP_KEYS`:
    - `station_status`: `subset = ["system_id", "station_id", "last_reported"]`, giữ bản mới nhất theo `["ingest_ts", "fetched_at"]`.
    - `station_information`: `subset = ["system_id", "station_id", "event_date"]`, giữ bản mới nhất theo `["updated_at", "fetched_at"]`.
    - `weather`: `subset = ["location_id", "time"]`, giữ bản mới nhất theo `["fetch_time", "fetched_at"]`.
  - Ghi đè tệp `silver/<dataset>/date=YYYY-MM-DD/data.parquet` (nén Snappy) cho từng `event_date` $\rightarrow$ đảm bảo **Idempotency** khi chạy lại job cho cùng một ngày.

### 3.3. Giai đoạn 3: Báo cáo Chất lượng Dữ liệu (`batch/data_quality.py`)
Hàm `generate_daily_report(cfg, target_date)` đánh giá chất lượng ngày `target_date` theo 3 nhóm chỉ số:
1. **Kiểm tra theo Dataset (`_inspect_dataset_for_date()`)**:
   - Đọc phân vùng Bronze ngày `target_date` (`year=/month=/day=`), đếm `bronze_rows`, `schema_valid_rows`, `schema_invalid_rows`, `schema_valid_rate`, `duplicate_count`, `duplicate_rate`, `cross_date_rows` (bản ghi nằm ở thư mục Bronze ngày N theo `fetched_at` nhưng `event_date` thực tế thuộc ngày khác).
   - Đọc `silver/<dataset>/date=<target_date>` và `silver/quarantine/<dataset>/date=<target_date>`.
2. **Kiểm tra lỗ hổng trạm (`_compute_station_gaps()`)**:
   - Đối chiếu tập `(system_id, station_id)` báo cáo trong `station_status` với danh mục chuẩn trong `station_information` (lùi về ngày gần nhất nếu hôm đó chưa poll `station_information`).
   - Tính `station_coverage_rate`, danh sách giờ thiếu trong 24h UTC (`missing_hours_utc`), và `stale_stations_count` (số trạm có bản tin cuối cùng trễ `snapshot_ts - last_reported > OFFLINE_STATION_MINUTES = 5 phút`).
3. **Kiểm tra lỗ hổng thời tiết (`_compute_weather_gaps()`)**:
   - Kiểm tra mỗi địa điểm trong `SYSTEM_TO_LOCATION` (`nyc`, `montreal`) có đủ `WEATHER_SLOTS_PER_DAY = 96` mốc 15 phút hay không, đếm `observed_rows`, `forecast_rows`, `null_counts` (`temperature_2m`, `precipitation`, `wind_speed_10m`).
4. **Đánh giá trạng thái tổng thể (`_evaluate_status()`)**:
   - `FAIL`: không có dữ liệu `station_status` hoặc `schema_valid_rate < 50%`.
   - `WARN`: `schema_valid_rate < 95%`, `station_coverage_rate < 90%`, thiếu giờ UTC, có trạm stale > 5 phút, hoặc thời tiết phủ `< 80%`.
   - `PASS`: đạt tất cả ngưỡng.
5. **Đầu ra**: Ghi `report.json` và `summary.parquet` (theo `SUMMARY_SCHEMA`) vào `gold/dq_reports/date=YYYY-MM-DD/`.

---

## 4. Điều phối với Apache Airflow (`batch/dags/daily_batch_dag.py`)

```mermaid
flowchart LR
    T1["wait_for_bronze_partition<br/>(PythonSensor: mode='reschedule',<br/>poke=60s, timeout=3600s)"]
    T2["bronze_to_silver<br/>(BashOperator:<br/>python -m batch.bronze_to_silver --date ds)"]
    T3["data_quality_report<br/>(BashOperator:<br/>python -m batch.data_quality --date ds)"]
    ERR["on_failure_callback:<br/>notify_task_failure() -> Telegram Bot"]

    T1 -->|Bronze Parquet tồn tại| T2 --> T3
    T1 -.->|Timeout / Error| ERR
    T2 -.->|Fail sau 2 retries| ERR
    T3 -.->|Fail sau 2 retries| ERR
```

- **Lịch chạy**: `schedule="15 0 * * *"` (00:15 UTC hằng ngày), `catchup=False`, `max_active_runs=1`, `retries=2`, `retry_delay=5 phút`.
- **`wait_for_bronze_partition`**: Dùng `PythonSensor` với `mode="reschedule"` (nhả worker slot giữa các lần kiểm tra mỗi 60s, tránh deadlock trên `SequentialExecutor`), gọi `bronze_partition_exists(target_date="{{ ds }}")`.
- **Failure Recovery**: Khi task thất bại quá 2 lần retry, callback `notify_task_failure()` tự động gọi `https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/sendMessage` gửi cảnh báo.

---

## 5. So sánh Chức năng Đã Triển Khai vs. Kế hoạch ở Batch Layer

- **Đã hoàn thành**: `kafka_to_bronze.py`, `bronze_to_silver.py`, `data_quality.py`, `daily_batch_dag.py`, `storage.py`, `tests/test_batch_pipeline.py`.
- **Chưa triển khai (`Planned / Missing`)**:
  - Chưa có script `silver_to_gold.py` để tính tổng hợp theo giờ (`station_hourly` / `station_profile_24h`, lọc xe tải theo `TRUCK_DELTA_THRESHOLD = 8` trong `batch/config.py`) và đẩy dữ liệu sang hai bảng `bigdata.station_flow_batch` và `bigdata.batch_watermark` đã khai báo sẵn trong `serving/clickhouse/init/020_batch.sql`.
  - Hiện tại `batch/README.md` đã ghi nhận rõ: `data_quality.py` xuất báo cáo ra `gold/dq_reports/` thay vì ghi thẳng vào ClickHouse.
