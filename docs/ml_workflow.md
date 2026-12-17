# Quy Trình Học Máy (Machine Learning Workflow)

Tầng Học Máy (`ml/`) đảm nhiệm việc trích xuất đặc trưng chuẩn hóa (Batch & Online parity), xây dựng mô hình cơ sở (Baseline), phân cụm hành vi trạm xe đạp, dự báo số xe khả dụng đa chân trời (15 phút, 30 phút, 60 phút), đánh giá mô hình và quản lý phiên bản mô hình (Model Registry).

---

## 1. Cấu trúc Thư mục & Thành phần của `ml/`

| File | Trách nhiệm chính |
| :--- | :--- |
| `ml/feature_schema.json` | Định nghĩa schema chuẩn (v1.0.0, task `ML-1`) cho bảng đặc trưng 5 phút (`feature_ts`, `event_date`), đồng bộ với bảng Gold `forecast_features` (`BAT-T6`). |
| `ml/features.py` | **ML-02**: Module trích xuất đặc trưng dùng chung cho cả Batch (`build_features_batch`) và Online/Real-time (`build_features_at`), đảm bảo tính nhân quả (causal as-of backward). |
| `ml/evaluation.py` | **ML-03**: Khung đánh giá mô hình dự báo: chia tập dữ liệu theo thời gian (`time_based_split`), tính `MAE`, `RMSE` và đánh giá đa chân trời (`evaluate_horizons`). |
| `ml/baseline.py` | **ML-03**: Mô hình cơ sở `MovingAverageBaseline` sử dụng `rolling_mean_30m_bikes` (fallback về `bikes_available`) để làm mốc so sánh. |
| `ml/clustering.py` | **ML-04**: Phân cụm trạm theo hành vi sử dụng bằng `KMeansClusterer` (`k-means++`, z-score scaling, mặc định `k=3`), xuất kết quả cho bảng ClickHouse `bigdata.station_cluster_batch`. |
| `ml/forecasting.py` | **ML-05**: Mô hình dự báo `LightGBMForecaster` huấn luyện riêng một `LGBMRegressor` cho từng chân trời (15m, 30m, 60m) và xuất báo cáo so sánh với Baseline. |
| `ml/registry.py` | **ML-06**: Quản lý phiên bản mô hình (`models/vN/`, tự động promote lên `models/latest/` khi vượt Baseline) trên Local hoặc S3/SeaweedFS, và ghi metrics vào ClickHouse `bigdata.model_metrics`. |
| `ml/inference.py` | **ML-07**: Dịch vụ suy luận thời gian thực mỗi 5 phút: đọc `station_status_rt`, `dim_station`, `weather_latest` từ ClickHouse, tạo đặc trưng nhân quả, nạp `models/latest` và ghi dự báo vào `bigdata.forecast_rt`. |
| `ml/forecast_accuracy.py` | **ML-08**: So sánh dự báo lịch sử (`forecast_rt`) với số xe thực tế theo `(model_version, horizon_minutes)` để tạo bảng đánh giá `bigdata.forecast_accuracy`. |
| `batch/dags/nightly_ml_retrain_dag.py` | **ML-08**: DAG Airflow (`gbfs_nightly_ml_retrain`, chạy hằng đêm lúc 02:00 UTC) đánh giá độ chính xác dự báo, huấn luyện lại LightGBM và phân cụm trạm. |
| `ml/test_*.py` | Bộ kiểm thử đơn vị cho từng module: `test_features.py`, `test_baseline.py`, `test_clustering.py`, `test_forecasting.py`, `test_registry.py`, `test_inference.py`, `test_forecast_accuracy.py`. |

---

## 2. Kiến trúc & Luồng Dữ liệu ML

```mermaid
flowchart LR
    Silver["Silver / Gold Tables\n(station_status, station_info, weather)"] --> FE["ml/features.py\n(5-min Causal Features)"]
    FE --> Split["ml/evaluation.py\ntime_based_split (70/15/15)"]
    FE --> Cluster["ml/clustering.py\nKMeansClusterer (k=3)"]
    Cluster --> CHCluster["ClickHouse\nbigdata.station_cluster_batch"]

    Split --> Base["ml/baseline.py\nMovingAverageBaseline"]
    Split --> LGBM["ml/forecasting.py\nLightGBMForecaster (15m, 30m, 60m)"]

    Base --> Eval["ml/evaluation.py\nMAE / RMSE Comparison"]
    LGBM --> Eval
    Eval --> Reg["ml/registry.py\nArtifactStore (Local / S3)"]
    Reg --> Models["models/vN/ & models/latest/\n(model.pkl, metrics.json, feature_schema.json)"]
    Reg --> CHMetrics["ClickHouse\nbigdata.model_metrics"]

    Models --> Inf["ml/inference.py\nReal-time 5-min Inference"]
    Inf --> CHForecast["ClickHouse\nbigdata.forecast_rt"]
    CHForecast --> Acc["ml/forecast_accuracy.py\nForecast vs Actuals"]
    Acc --> CHAcc["ClickHouse\nbigdata.forecast_accuracy"]
```

---

## 3. Chi tiết từng Thành phần

### 3.1. Schema & Trích xuất Đặc trưng (`ml/feature_schema.json`, `ml/features.py`)
- **Độ phân giải & Tính nhân quả**:
  - Lưới thời gian cố định **5 phút** (`FEATURE_BUCKET_MINUTES = 5`), múi giờ **UTC**, cột mốc thời gian `feature_ts` (`timestamp[us, tz=UTC]`) và cột phân vùng `event_date` (`YYYY-MM-DD`).
  - Mọi đặc trưng tại `feature_ts` chỉ sử dụng dữ liệu có timestamp $\le$ `feature_ts` (**as-of backward**), tuyệt đối không rò rỉ dữ liệu tương lai.
  - **Batch & Online Parity**: `build_features_batch()` (xử lý lịch sử) và `build_features_at()` (xử lý tại một thời điểm `t`) dùng chung lõi tính toán để đảm bảo giá trị đặc trưng giống hệt nhau giữa lúc huấn luyện và lúc suy luận thời gian thực.
- **Nhóm cột định danh (`IDENTIFIER_COLUMNS`)**: `system_id`, `station_id`, `location_id` (ánh xạ từ `SYSTEM_TO_LOCATION`), `event_date`, `feature_ts`.
- **23 đặc trưng đầu vào (`MODEL_FEATURE_COLUMNS`)**:
  - *Trạng thái trạm*: `bikes_available`, `docks_available`, `ebikes_available`, `capacity`, `occupancy_rate`.
  - *Độ trễ (Lags)*: `lag_5m_bikes`, `lag_15m_bikes`, `lag_30m_bikes`, `lag_60m_bikes`.
  - *Biến động & Trung bình trượt*: `delta_15m_bikes`, `delta_30m_bikes`, `rolling_mean_30m_bikes`.
  - *Thời gian (chu kỳ)*: `hour_utc`, `minute_utc`, `day_of_week`, `is_weekend`, `sin_hour`, `cos_hour`.
  - *Thời tiết*: `temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m`, `weather_code`.
- **Biến mục tiêu (`LABEL_COLUMNS`)**: `label_bikes_15m`, `label_bikes_30m`, `label_bikes_60m`.

### 3.2. Khung Đánh giá & Mô hình Baseline (`ml/evaluation.py`, `ml/baseline.py`)
- **Chia tập dữ liệu (`time_based_split`)**:
  - Chia theo thứ tự thời gian dựa trên các mốc `feature_ts` duy nhất (mặc định: `train=0.70`, `val=0.15`, `test=0.15`).
  - Tất cả các trạm có cùng `feature_ts` được giữ trong cùng một tập để tránh rò rỉ dữ liệu xuyên trạm theo thời gian (cross-station temporal leakage).
- **Chỉ số đánh giá (`evaluate_horizons`)**:
  - Tính `mae`, `rmse` và `n_samples` cho từng chân trời (`15m`, `30m`, `60m`) cùng giá trị trung bình `overall`.
- **Baseline (`MovingAverageBaseline`)**:
  - Dự báo số xe tương lai bằng `rolling_mean_30m_bikes` (nếu thiếu sẽ fallback về `bikes_available`).
  - Hỗ trợ chạy nhanh qua CLI với dữ liệu tổng hợp (`python -m ml.baseline --synthetic`) hoặc file Parquet/CSV (`--input`).

### 3.3. Phân cụm Trạm K-Means (`ml/clustering.py`)
- **Tổng hợp đặc trưng trạm (`build_station_features`)**: Gom nhóm theo `(system_id, station_id)` tạo 7 đặc trưng (`CLUSTER_FEATURE_COLS`): `avg_occupancy`, `std_occupancy`, `avg_inflow`, `avg_outflow`, `avg_net_flow`, `total_activity`, `peak_ratio` (tỷ lệ hoạt động trong giờ cao điểm 7–9h, 17–19h).
- **Thuật toán (`KMeansClusterer`)**:
  - Chuẩn hóa z-score (`_scale`) và khởi tạo tâm cụm bằng `k-means++` (`random_state=42`, `max_iter=300`, `tol=1e-6`).
  - Mặc định `k=3` với 3 nhãn cụm (`DEFAULT_CLUSTER_NAMES_3`): `low_activity_residential`, `balanced_commuter`, `high_traffic_hub`.
- **Đầu ra**: Định dạng bản ghi sẵn sàng ghi vào bảng ClickHouse `bigdata.station_cluster_batch`.

### 3.4. Dự báo LightGBM Đa Chân Trời (`ml/forecasting.py`)
- **Kiến trúc (`LightGBMForecaster`)**:
  - Tự động chọn các cột đặc trưng số hợp lệ từ `feature_schema.json` (`select_feature_columns`), loại bỏ cột định danh và `label_*`.
  - Huấn luyện độc lập một `lgb.LGBMRegressor` cho mỗi chân trời (15m, 30m, 60m).
  - Tham số mặc định: `objective="regression"`, `n_estimators=200`, `learning_rate=0.05`, `num_leaves=31`, `random_state=42`, `n_jobs=-1`.
  - Khi có `val_df`, tự động kích hoạt `lgb.early_stopping(stopping_rounds=20)`.
- **Đánh giá so sánh**: Xuất báo cáo so sánh MAE, RMSE và phần trăm cải thiện của LightGBM so với `MovingAverageBaseline`.

### 3.5. Model Registry & Lưu trữ Metrics (`ml/registry.py`)
- **Lưu trữ Artifact (`ArtifactStore`)**:
  - Hỗ trợ 2 backend: `LocalArtifactStore` (hệ thống file cục bộ cho dev/test) và `S3ArtifactStore` (S3/MinIO/SeaweedFS qua `boto3`, mặc định bucket `models`, endpoint `http://localhost:8333`).
- **Quản lý phiên bản & Promote**:
  - Mỗi lần đăng ký tạo phiên bản tuần tự `models/vN/` (`v1`, `v2`, ...) chứa 3 file: `model.pkl`, `metrics.json`, `feature_schema.json`.
  - Nếu mô hình mới có kết quả tốt hơn Baseline, hệ thống tự động sao chép (promote) lên `models/latest/`.
- **Ghi nhận Metrics**: Định dạng và ghi các dòng kết quả đánh giá vào bảng ClickHouse `bigdata.model_metrics`.

### 3.6. Suy luận Thời gian thực (`ml/inference.py`)
- **Đọc dữ liệu đầu vào (`ClickHouseForecastReader`)**:
  - Truy vấn `station_status_rt FINAL` (trong khoảng `lookback_minutes`, mặc định `90` phút), `dim_station FINAL` và `weather_latest FINAL` từ ClickHouse.
- **Chu trình suy luận (`run_once`, `run_loop`)**:
  - Làm tròn mốc thời gian hiện tại xuống bội số 5 phút UTC (`floor_to_bucket`).
  - Nạp mô hình mới nhất từ `models/latest` qua `load_model_bundle`.
  - Tạo đặc trưng nhân quả tại thời điểm hiện tại bằng `build_features_at(..., include_labels=False)` (đảm bảo parity với lúc huấn luyện).
  - Dự báo đa chân trời (`HORIZONS = (15, 30, 60)`), khử trùng lặp theo `(system_id, station_id, target_ts, horizon_min, model_name)` qua `build_forecast_rt_rows` và ghi vào bảng ClickHouse `bigdata.forecast_rt`.
  - Hỗ trợ chạy liên tục theo chu kỳ 5 phút (`DEFAULT_INTERVAL_SECONDS = 300`).

### 3.7. Đánh giá Độ chính xác Dự báo (`ml/forecast_accuracy.py`)
- **Chuẩn hóa & Khớp thời gian (`evaluate_forecast_accuracy`)**:
  - Hỗ trợ cả định dạng dự báo *long* (`horizon_minutes`, `predicted_bikes`) lẫn *wide* (`pred_bikes_15m`, `pred_bikes_30m`, `pred_bikes_60m`).
  - Khớp giá trị dự báo với số xe thực tế bằng `pd.merge_asof(..., direction="nearest")` theo `(system_id, station_id)` và `target_ts` vs `actual_ts` trong ngưỡng `tolerance_minutes` (mặc định `5` phút).
- **Chỉ số & Đầu ra**:
  - Tính `mae`, `rmse`, `bias`, `n_samples` theo từng nhóm `(model_version, horizon_minutes)` cho các chân trời `HORIZONS_MINUTES = (15, 30, 60)`.
  - Định dạng bản ghi qua `format_clickhouse_rows` để ghi vào bảng ClickHouse `bigdata.forecast_accuracy`.
  - Hỗ trợ chạy qua CLI với `--synthetic` hoặc file Parquet/CSV (`--forecasts`, `--actuals`, `--output`).

---

## 4. Kiểm thử (`ml/test_*.py`)

Toàn bộ các module trong `ml/` đều có bộ unit test đi kèm:
- `ml/test_features.py`: Kiểm tra parity giữa batch và online, tính nhân quả as-of backward.
- `ml/test_baseline.py`: Kiểm tra `MovingAverageBaseline` và CLI `--synthetic`.
- `ml/test_clustering.py`: Kiểm tra `build_station_features` và `KMeansClusterer`.
- `ml/test_forecasting.py`: Kiểm tra `LightGBMForecaster` và báo cáo so sánh với baseline.
- `ml/test_registry.py`: Kiểm tra đánh số phiên bản `vN`, promote `latest/` trên `LocalArtifactStore` và format dữ liệu `bigdata.model_metrics`.
- `ml/test_inference.py`: Kiểm tra `floor_to_bucket`, `build_forecast_rt_rows`, `run_once` và `run_loop` với reader/writer giả lập.
- `ml/test_forecast_accuracy.py`: Kiểm tra chuẩn hóa wide/long, khớp `merge_asof`, tính `mae`/`rmse`/`bias` và format dữ liệu `bigdata.forecast_accuracy`.
