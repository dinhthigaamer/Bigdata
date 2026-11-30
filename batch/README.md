# Tầng Batch (`batch/`) — BAT-T1 → BAT-T4

## 1. Đã làm (theo tuần)

- **BAT-T1 (`config.py`, `storage.py`, `docker-compose.yml`, `s3.json`, `requirements.txt`):** Dựng SeaweedFS 3.71 (S3 API cổng 8333, cấu hình qua `s3.json`), cụm Spark 3.5.1 (ghim `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` + Java 17), Airflow 2.9.2 và hàm đọc/ghi Parquet dùng chung cho local & `s3a`.
- **BAT-T2 (`kafka_to_bronze.py`):** Job C đọc Kafka hoặc `out/*.jsonl`, giữ nguyên `raw_envelope` ghi xuống Bronze Parquet phân vùng `year=YYYY/month=MM/day=DD/hour=HH/` kèm commit offset.
- **BAT-T3 (`bronze_to_silver.py`):** Kiểm tra schema qua `common.envelope.parse_envelope`, chuẩn hóa UTC, khử trùng lặp ghi Silver (`date=YYYY-MM-DD`) và tách bản ghi lỗi (`missing_last_reported`, JSON/schema lỗi) vào `silver/quarantine/`.
- **BAT-T4 (`data_quality.py`, `dags/daily_batch_dag.py`, `tests/test_batch_pipeline.py`):** Xuất báo cáo chất lượng dữ liệu hằng ngày (tỷ lệ đúng schema, trùng lặp, lỗ hổng trạm & thời tiết) và DAG Airflow `gbfs_daily_batch_pipeline` chạy 00:15 UTC (sensor chờ Bronze → `bronze_to_silver` → `data_quality`, retry 2 lần, cảnh báo Telegram khi lỗi).

## 2. Điều chỉnh chính so với kế hoạch (`plan_4_person.xlsx`)

- Thay `minio/minio` & `minio/mc` bằng `SeaweedFS 3.71` làm S3 store mặc định (do MinIO đã gỡ image chính thức khỏi Docker Hub và cổng `9000` trùng với ClickHouse trong `docker-compose.yml` ở root).
- Thêm chế độ `STORAGE_BACKEND=local` (PyArrow/Pandas) bên cạnh `s3a` để chạy & kiểm thử cục bộ không cần dựng Docker.
- `kafka_to_bronze.py` hỗ trợ đọc thêm `out/*.jsonl` (ngoài Kafka) và tự bỏ qua bản ghi `ingestion.dlq` mới từ Ingestion Layer.
- `data_quality.py` xuất `report.json` + `summary.parquet` dưới `gold/dq_reports/date=YYYY-MM-DD/` thay vì ghi thẳng vào ClickHouse (sẽ nối sang bảng Serving sau).
- Chỉnh ngưỡng lọc xe tải `TRUCK_DELTA_THRESHOLD` từ `15` xuống `8` (khớp Speed Layer) và gom cấu hình ngưỡng vào `batch/config.py`.
- Tách thư viện riêng của Batch vào `batch/requirements.txt` để không sửa `requirements.txt` chung ở root.

## 3. Biến môi trường cấu hình

| Biến | Mặc định | Tác dụng |
| :--- | :--- | :--- |
| `STORAGE_BACKEND` | `local` | Chọn nơi lưu Parquet: `local` (`./data`) hoặc `s3a` (SeaweedFS/S3). |
| `S3_ENDPOINT` | `http://localhost:8333` | Địa chỉ S3 API (SeaweedFS mặc định cổng 8333). |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Địa chỉ Kafka cho Job C. |
| `TRUCK_DELTA_THRESHOLD` | `8` | Ngưỡng biến thiên xe (`|ΔBikes| > 8`) lọc nhiễu xe tải điều phối. |
| `OFFLINE_STATION_MINUTES` | `5` | Ngưỡng coi trạm mất kết nối trong báo cáo chất lượng. |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | *(trống)* | Bật gửi cảnh báo Telegram khi DAG Airflow lỗi. |


