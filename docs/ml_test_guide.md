# Hướng dẫn Kiểm thử ML Module (`ml/`)

Tài liệu này hướng dẫn cách kiểm thử toàn bộ luồng ML: unit test, huấn luyện & đăng ký mô hình (so sánh Baseline + `models/latest/`), suy luận thời gian thực 5 phút, DAG huấn luyện lại mỗi 7 ngày và chạy với Docker Compose.

---

## 1. Chạy Unit Test (không cần Docker/ClickHouse/S3)

Dùng Python trong `venv` của dự án:

```bash
./venv/bin/pytest ml/ -v
```

Chạy riêng từng module khi cần debug:

```bash
./venv/bin/pytest ml/test_features.py -v
./venv/bin/pytest ml/test_baseline.py -v
./venv/bin/pytest ml/test_clustering.py -v
./venv/bin/pytest ml/test_forecasting.py -v
./venv/bin/pytest ml/test_registry.py -v
./venv/bin/pytest ml/test_inference.py -v
./venv/bin/pytest ml/test_forecast_accuracy.py -v
```

Kỳ vọng: **30/30 test PASS** (bao gồm `test_champion_comparison_controls_promotion`, `test_cli_synthetic_and_output_json`, `test_clickhouse_reader_sql_matches_schema`).

---

## 2. Test nhanh CLI bằng dữ liệu giả lập (local)

### 2.1. Huấn luyện, đăng ký và so sánh Champion vs Challenger
```bash
# Lần 1: tạo models/v1 và promote lên models/latest
./venv/bin/python -m ml.forecasting --synthetic --register --store-dir ./tmp_ml_store --run-id test-v1

# Lần 2: train ứng viên mới, so sánh với Baseline VÀ models/latest hiện tại
./venv/bin/python -m ml.forecasting --synthetic --register --store-dir ./tmp_ml_store --run-id test-v2
```

Kiểm tra kết quả JSON trả về ở trường `"registry"`:
- `version`: tăng tuần tự (`v1`, `v2`, ...).
- `beats_baseline`: `true` nếu MAE trung bình tốt hơn `MovingAverageBaseline`.
- `beats_champion`: `true` nếu MAE trung bình nhỏ hơn hẳn `models/latest` hiện tại.
- `promoted_to_latest`: chỉ `true` khi **cả hai** đều `true`.

Kiểm tra file artifact:
```bash
ls -la ./tmp_ml_store/models/ ./tmp_ml_store/models/latest/
cat ./tmp_ml_store/models/latest/latest.json
```

(Dọn sau khi test xong: `rm -rf ./tmp_ml_store`.)

### 2.2. Phân cụm K-Means & Đánh giá độ chính xác
```bash
./venv/bin/python -m ml.clustering --synthetic --output-json /tmp/clusters.json
./venv/bin/python -m ml.forecast_accuracy --synthetic --output /tmp/forecast_accuracy.json
```

---

## 3. Test tích hợp với Docker Compose (`ml-inference` + Airflow 7 ngày)

### 3.1. Kiểm tra cú pháp Docker Compose
```bash
docker compose config --services
```
Kỳ vọng thấy service **`ml-inference`** trong danh sách.

### 3.2. Khởi động dịch vụ & theo dõi log suy luận
```bash
docker compose up -d --build ml-inference
docker compose logs -f ml-inference
```

Lưu ý:
- Lần đầu khởi động cần có sẵn model ở `models/latest/` (trên SeaweedFS bucket `models`). Nếu chưa có, có thể seed 1 model thử nghiệm trước:
  ```bash
  ./venv/bin/python -m ml.forecasting --synthetic --register --run-id seed-v1
  ```
  (hoặc truyền `--store-dir /app/ml/artifacts` trong `docker-compose.yml` nếu muốn chạy cục bộ).
- Chạy 1 chu kỳ suy luận thủ công trong container để kiểm tra ngay:
  ```bash
  docker compose exec ml-inference python -m ml.inference --once
  ```

### 3.3. Kiểm tra dữ liệu dự báo trong ClickHouse
```bash
docker compose exec clickhouse clickhouse-client \
  --user bigdata --password bigdata123 \
  --query "SELECT model_version, horizon_min, count() AS rows, max(forecast_ts) AS last_ts FROM bigdata.forecast_rt GROUP BY model_version, horizon_min ORDER BY horizon_min;"
```

Kiểm tra idempotent (chạy lại `--once` trong cùng cửa sổ 5 phút không làm tăng số dòng sau `FINAL`):
```bash
docker compose exec clickhouse clickhouse-client \
  --user bigdata --password bigdata123 \
  --query "SELECT count() FROM bigdata.forecast_rt FINAL;"
```

### 3.4. Kiểm tra DAG huấn luyện lại mỗi 7 ngày trên Airflow
1. Khởi động (hoặc restart) container `airflow` để nạp thêm `lightgbm`, `boto3`:
   ```bash
   docker compose up -d airflow
   ```
2. Mở Airflow UI tại `http://localhost:8088`, kiểm tra DAG **`gbfs_nightly_ml_retrain`**:
   - Schedule hiển thị: **7 days** (`timedelta(days=7)`).
   - Trigger chạy thử (Manual Trigger) và xem log 3 task:
     `evaluate_forecast_accuracy` → `retrain_and_register_model` → `recluster_stations`.
3. Kiểm tra biến môi trường tùy chọn trong `airflow` nếu chạy dữ liệu thật:
   - `ML_FEATURES_PATH`: đường dẫn file Parquet bảng Gold `forecast_features`.
   - `ML_FORECASTS_PATH`, `ML_ACTUALS_PATH`: nguồn đánh giá `forecast_accuracy`.
   - `ML_STORE_DIR`: nếu muốn lưu model vào thư mục local thay vì S3/SeaweedFS.
   - `ML_WRITE_CH=1`: bật ghi metrics vào `bigdata.model_metrics`.
4. Nếu mô hình mới được promote lên `models/latest/`, chu kỳ 5 phút tiếp theo của `ml-inference` sẽ tự động nạp `model_version` mới mà không cần restart container.
