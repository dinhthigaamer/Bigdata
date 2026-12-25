### Task ID and Name
**EXT-04 (`BAT-E1`) — Cho Job C nhận topic `vehicle.status` và ghi Bronze Parquet**

### Objective
Bật luồng ingest topic `vehicle.status` (`record_type == "free_bike_status"`) trong `batch/config.py` và `batch/kafka_to_bronze.py` để dữ liệu xe tự do được lưu nguyên bản vào `bronze/vehicle_status/year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet`, đồng thời cập nhật unit test cũ vốn assert hành vi skip `vehicle.status`.

### Prerequisites
- `EXT-01` đã hoàn thành (`FreeBikeStatusEnvelope` có `key()` đúng và nằm trong `AnyEnvelope`).

### Files to Modify
- `batch/config.py`
- `batch/kafka_to_bronze.py`
- `batch/bronze_to_silver.py` (guard nhỏ 1 dòng khi `--dataset all` nếu chưa có trong `DEDUP_KEYS`)
- `batch/tests/test_batch_pipeline.py`

### Files to Create
- Không tạo file mới.

### Implementation Steps
1. Sửa `batch/config.py`:
   - Trong `TOPIC_TO_DATASET`, thêm dòng `"vehicle.status": "vehicle_status"`:
     ```python
     TOPIC_TO_DATASET: Dict[str, str] = {
         "station.status": "station_status",
         "station.info": "station_information",
         "weather": "weather",
         "vehicle.status": "vehicle_status",
     }
     ```
   - Chú ý `ALL_DATASETS` và `ALL_TOPICS` tự sinh từ `TOPIC_TO_DATASET`, nên `ensure_local_layout` và `read_kafka` tự động bao gồm `vehicle.status` / `vehicle_status`!
2. Tránh làm lỗi `bronze_to_silver.py --dataset all` trước khi hoàn thành `EXT-08`:
   - Trong `batch/bronze_to_silver.py`, sửa 1 dòng trong `main()`:
     ```python
     datasets = [ds for ds in ALL_DATASETS if ds in DEDUP_KEYS] if args.dataset == "all" else [args.dataset]
     ```
     Khi `EXT-08` thêm `"vehicle_status"` vào `DEDUP_KEYS`, dòng này tự động bao gồm cả 4 dataset.
   - Giữ nguyên `batch/data_quality.py` (không sửa ở task này). Test `test_bronze_to_silver_and_data_quality_report` không tạo dữ liệu `bronze/vehicle_status/` nên `bronze_rows == 0` chỉ sinh cảnh báo (`overall_status` vẫn giữ `"WARN"`).
   - `read_files` và `read_kafka` trong `batch/kafka_to_bronze.py` dùng `ALL_TOPICS`, nên tự động nhận `"vehicle.status"` ngay sau bước 1.
3. Sửa `batch/kafka_to_bronze.py`:
   - `RECORD_TYPE_TO_TOPIC`: thêm `"free_bike_status": "vehicle.status"`.
   - `SKIPPED_FILE_PREFIXES`: đổi thành `("ingestion.dlq", "dlq.", "raw.http_response")` (bỏ `"vehicle.status."`).
   - `_extract_record`: đổi `if record_type in ("dlq", "raw_response", "free_bike_status"):` thành `if record_type in ("dlq", "raw_response"):`.
   - Cập nhật docstring của `read_files` cho khớp.
4. Sửa `batch/tests/test_batch_pipeline.py`:
   - Tại dòng 258–264 (`test_new_topics_skip_raw_and_corrupt_bronze_parquet`):
     - Đổi assertion thành kiểm tra `stats.get("station_status") == 1` **AND** `stats.get("vehicle_status") == 1`, còn `raw.http_response` vẫn không được nạp.
     - *(Ghi chú: dòng mẫu `vehicle.status.lyft_nyc.jsonl` ở dòng 259 chỉ có `{"bike_id":"b1"}`, `kafka_to_bronze` vẫn nạp nguyên `raw_envelope` vào Bronze mà không validate payload.)*
     - Đổi tên test hoặc thêm docstring giải thích cập nhật theo `BAT-E1`.
   - Test `test_bronze_to_silver_and_data_quality_report` không tạo dữ liệu `bronze/vehicle_status/`, nên `overall_status` vẫn giữ `"WARN"` (không fail).

### Interface Contracts
- Bronze dataset mới: `vehicle_status`
- Đường dẫn phân vùng: `<bronze>/vehicle_status/year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet`
- Schema Parquet: giữ nguyên `BRONZE_SCHEMA` (`topic`, `message_key`, `raw_envelope`, `schema_version`, `record_type`, `system_id`, `fetched_at`, `bronze_ingest_ts`).

### Expected Results
- Khi chạy `./venv/bin/python -m batch.kafka_to_bronze --file out/vehicle.status.veo-nyc.jsonl`: tạo file `.parquet` trong `data/bronze/vehicle_status/year=.../` (hoặc S3A `s3a://bronze/vehicle_status/...`).
- Khi chạy với Kafka live: consumer `gbfs-batch-bronze-writer` subscribe cả `station.status`, `station.info`, `weather`, `vehicle.status`.

### Acceptance Criteria
- [ ] `TOPIC_TO_DATASET["vehicle.status"] == "vehicle_status"`.
- [ ] `kafka_to_bronze.py` nạp được cả file JSONL và Kafka topic `vehicle.status` vào `bronze/vehicle_status/...`.
- [ ] `ingestion.dlq`, `dlq.*`, `raw.http_response` vẫn tiếp tục bị bỏ qua.
- [ ] Toàn bộ test `batch/tests/` pass.

### Testing Requirements
```bash
./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v
```
Kiểm tra thêm với file thật (local temp dir để không làm bẩn `data/`):
```bash
STORAGE_BACKEND=local LOCAL_DATA_DIR=/tmp/test_bronze_ext04 ./venv/bin/python -m batch.kafka_to_bronze --file out/vehicle.status.veo-nyc.jsonl
```

### Potential Risks
- `batch/tests/test_batch_pipeline.py` có thể có assertion cũ kiểm tra đúng 3 dataset (`station_status`, `station_information`, `weather`) trong `data_quality` — đọc toàn bộ `test_batch_pipeline.py` trước khi sửa và giữ `data_quality` không fail nếu chưa có `vehicle_status`.
- Lưu ý trong `batch/kafka_to_bronze.py`, `read_files` dùng `default_topic = next((t for t in KNOWN_TOPIC_PREFIXES if path.name.startswith(t)), "station.status")` — đã tự động khớp `"vehicle.status"` sau khi thêm vào `TOPIC_TO_DATASET`.

### Completion Checklist
- [ ] Đã sửa `batch/config.py`.
- [ ] Đã sửa `batch/kafka_to_bronze.py`.
- [ ] Đã cập nhật `batch/tests/test_batch_pipeline.py`.
- [ ] Đã xác minh Bronze Parquet sinh ra cho `vehicle.status` và toàn bộ batch unit tests pass.
