# Tầng Batch (`batch/`) — BAT-T1 → BAT-T7

## 1. Đã làm (theo tuần)

- **BAT-T1 (`config.py`, `storage.py`, `docker-compose.yml`, `s3.json`, `requirements.txt`):** Dựng SeaweedFS 3.71 (S3 API cổng 8333, cấu hình qua `s3.json`), cụm Spark 3.5.1 (ghim `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` + Java 17), Airflow 2.9.2 và hàm đọc/ghi Parquet dùng chung cho `local` & `s3a`.
- **BAT-T2 (`kafka_to_bronze.py`):** Job C đọc Kafka (`station.status`, `station.info`, `weather`) hoặc `out/*.jsonl`, bỏ qua DLQ/`raw_response`, giữ nguyên `raw_envelope` ghi xuống Bronze Parquet phân vùng `year=YYYY/month=MM/day=DD/hour=HH/` kèm commit offset.
- **BAT-T3 (`bronze_to_silver.py`):** Kiểm tra schema qua `common.envelope.parse_envelope`, chuẩn hóa UTC, bỏ qua file Bronze Parquet hỏng/rỗng, khử trùng lặp ghi Silver (`date=YYYY-MM-DD`) và tách bản ghi lỗi vào `silver/quarantine/`.
- **BAT-T4 (`data_quality.py`, `dags/daily_batch_dag.py`):** Xuất báo cáo chất lượng dữ liệu hằng ngày (`gold/dq_reports/date=YYYY-MM-DD/`) và DAG Airflow `gbfs_daily_batch_pipeline` chạy 00:15 UTC (`wait_for_bronze_partition >> bronze_to_silver >> data_quality_report >> silver_to_gold >> forecast_features >> gold_to_clickhouse`).
- **BAT-T5 (`silver_to_gold.py`):** Tổng hợp Silver → Gold `station_hourly` (lượt thuê/trả có lọc xe tải `|ΔBikes| > 8`, min/max/avg xe, độ lấp đầy, phút 0 xe/0 dock, tỷ lệ xe điện, nối bước qua ranh giới 00:00 UTC) và bảng `station_profile_24h` (`h00`..`h23`).
- **BAT-T6 (`forecast_features.py`, `gold_to_clickhouse.py`):** Tạo bảng đặc trưng ML 5 phút `gold/forecast_features/` (lag 5/15/30/60p, thời tiết as-of backward chống rò rỉ tương lai, nhãn 15/30/60p) và đẩy Batch View `station_flow_batch` + mốc T `batch_watermark` vào ClickHouse.
- **BAT-T7 (`bench_batch.py`, `BENCHMARK.md`, `storage.py`):** Tối ưu gộp file Parquet nhỏ theo giờ (`compact_bronze_day`), ghi partition nguyên tử xóa file cũ thừa (`write_parquet_partition_atomic`), đo thời gian toàn DAG trên dữ liệu tích lũy và kiểm chứng chạy lại idempotent.

## 2. Điều chỉnh chính so với kế hoạch (`plan_4_person.xlsx`)

- Thay `minio/minio` & `minio/mc` bằng `SeaweedFS 3.71` làm S3 store mặc định và bật cờ checksum AWS (`when_required`) trong `config.py`/`kafka_to_bronze.py` để tránh lỗi đọc/ghi Parquet trên SeaweedFS.
- Thêm chế độ `STORAGE_BACKEND=local` (PyArrow/Pandas) bên cạnh `s3a` để chạy & kiểm thử cục bộ không cần dựng Docker.
- Đồng bộ topic Kafka sang `station.status`, `station.info`, `weather` (vẫn hỗ trợ đọc file `gbfs.*.jsonl` cũ), bổ sung map `system_id` NYC mới (`lyft_nyc`, `bird-new-york`, `lime_new_york`, `veo-nyc`, `veo-nyq`) và đặt ngưỡng lọc xe tải `TRUCK_DELTA_THRESHOLD=8`.
- Bổ sung `parse_envelope_compat`, `parse_silver_row_fast` và `read_parquet_table_safe` trong `storage.py`; xử lý cuốn chiếu theo chunk (`SILVER_CHUNK_SIZE`) và nâng cỡ lô ghi Bronze (`BRONZE_BATCH_SIZE`) để giảm RAM/file nhỏ khi chạy dữ liệu lớn.

## 3. Biến môi trường cấu hình

| Biến | Mặc định | Tác dụng |
| :--- | :--- | :--- |
| `STORAGE_BACKEND` | `local` | Chọn nơi lưu Parquet: `local` (`./data`) hoặc `s3a` (SeaweedFS/S3). |
| `S3_ENDPOINT` | `http://localhost:8333` | Địa chỉ S3 API (SeaweedFS mặc định cổng 8333). |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Địa chỉ Kafka cho Job C. |
| `BRONZE_BATCH_SIZE` | `25000` | Ngưỡng gom lô bản ghi mỗi lần ghi file Parquet ở Job C. |
| `SILVER_CHUNK_SIZE` | `50000` | Cỡ chunk khi đọc/dedup Bronze → Silver & Data Quality để giới hạn RAM. |
| `TRUCK_DELTA_THRESHOLD` | `8` | Ngưỡng biến thiên xe (`|ΔBikes| > 8`) lọc nhiễu xe tải điều phối. |
| `OFFLINE_STATION_MINUTES` | `5` | Ngưỡng coi trạm mất kết nối trong báo cáo chất lượng. |
| `FEATURE_BUCKET_MINUTES` | `5` | Chu kỳ lưới thời gian (phút) cho bảng `forecast_features`. |
| `CH_HOST`, `CH_PORT`, `CH_DB` | `localhost`, `8123`, `bigdata` | Kết nối ClickHouse để nạp `station_flow_batch` và `batch_watermark`. |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | *(trống)* | Bật gửi cảnh báo Telegram khi DAG Airflow lỗi. |
