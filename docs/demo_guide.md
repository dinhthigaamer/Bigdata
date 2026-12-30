# Hướng Dẫn & Kịch Bản Demo Hệ Thống (`btl_bigdata`)

Tài liệu tổng hợp **kịch bản demo end-to-end (8–10 phút)** đã chạy thử trực tiếp trên stack Docker của dự án, cùng **cách xử lý các lỗi thường gặp**.

---

## 1. Chuẩn bị trước giờ demo (Pre-flight, làm trước 10–15 phút)

### 1.1. Khởi động stack

Đảm bảo file `.env` và external volume `btl_bigdata_seaweedfs_data` đã tồn tại (xem chi tiết tại [README.md](../README.md)), sau đó khởi chạy:

```bash
docker compose up -d --build
```

Kiểm tra trạng thái các container:

```bash
docker compose ps -a
```

**Trạng thái chuẩn:**
- 12 container chạy nền ở trạng thái `Up` (riêng `kafka`, `clickhouse`, và `seaweedfs` hiển thị `healthy`).
- 2 container khởi tạo 1 lần (`kafka-init`, `serving-init`) ở trạng thái `Exited (0)`.

### 1.2. Lấy mật khẩu Airflow & kiểm tra các cổng UI

Airflow chạy ở chế độ `standalone` nên **không có mật khẩu cố định** — mật khẩu được sinh ngẫu nhiên ở lần khởi tạo đầu tiên:

```bash
# Lấy mật khẩu đăng nhập user `admin` của Airflow
docker exec gbfs-airflow cat /opt/airflow/standalone_admin_password.txt
```

*(Nếu muốn đặt lại một mật khẩu cố định dễ nhớ trước khi demo, ví dụ `admin` / `admin`:)*

```bash
docker exec -it gbfs-airflow airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com \
  --password admin
```

Kiểm tra nhanh HTTP health của tất cả dịch vụ:

```bash
for u in http://localhost:3000/api/health http://localhost:8088/health http://localhost:8085/ http://localhost:4040/ http://localhost:8123/ping http://localhost:9333/cluster/status; do
  printf "%s -> " "$u"
  curl -s -o /dev/null -w "%{http_code}\n" --max-time 3 "$u"
done
```

Kỳ vọng: tất cả trả `200` (riêng `:4040` trả `302` là bình thường vì Spark UI redirect sang `/jobs/`).

### 1.3. Mở sẵn các tab trình duyệt

| Dịch vụ | Địa chỉ | Tài khoản mặc định |
| :--- | :--- | :--- |
| **Grafana** | `http://localhost:3000` | `admin` / `admin` |
| **Airflow Web UI** | `http://localhost:8088` | `admin` / *(lấy từ lệnh ở mục 1.2)* |
| **Spark Master UI** | `http://localhost:8085` | Không cần đăng nhập |
| **Spark Speed UI** | `http://localhost:4040` | Không cần đăng nhập |
| **ClickHouse HTTP** | `http://localhost:8123` | `bigdata` / `bigdata123` (DB: `bigdata`) |
| **SeaweedFS S3 / Master** | `http://localhost:8333` / `http://localhost:9333` | Xem `batch/s3.json` |

---

## 2. Kịch bản Demo End-to-End (8–10 phút)

| Thời gian | Phần | Lệnh / Thao tác kỹ thuật | Lời dẫn gợi ý | Kết quả hiển thị (Expected) |
| :--- | :--- | :--- | :--- | :--- |
| **0:00 – 1:00** | **1. Tổng quan kiến trúc** | `docker compose ps -a` | Giới thiệu bài toán giám sát xe đạp công cộng NYC (Lyft/Citi Bike, Lime, Veo) theo **kiến trúc Lambda**: Ingestion → Kafka → Speed Layer & Batch Layer → ClickHouse → Grafana. | Toàn bộ service nền `Up`/`healthy`, 2 init container `Exited (0)`. |
| **1:00 – 3:30** | **2. Ingestion & Speed Layer (Real-time)** | `./venv/bin/python -m ingestion.polling --once --sink kafka --kafka localhost:9092` | "Chạy một vòng thu thập dữ liệu live từ GBFS API và Open-Meteo, đẩy thẳng vào Kafka." *(Phải có `--sink kafka`, nếu không sẽ chỉ ghi file ra `./out`.)* | Log lấy `lyft_nyc` (~2520 trạm), `lime_new_york` (~1144 trạm, ~4083 xe), `veo-nyc`/`veo-nyq`, `weather/nyc` (20 bản ghi). |
| | | `docker logs --tail 15 spark-speed` | "Spark Structured Streaming tiêu thụ từ Kafka, kiểm tra chất lượng, tính trạng thái trạm và phát cảnh báo." | `[Metrics][Batch #N] ... input=... valid=...` và `[Batch #N] status_out=... \| status_rt=... \| alerts_emitted=...` |
| | | `docker exec clickhouse clickhouse-client -u bigdata --password bigdata123 -d bigdata -q "SELECT table, sum(rows) AS rows FROM system.parts WHERE database='bigdata' AND active GROUP BY table ORDER BY table FORMAT PrettyCompact"` | "Dữ liệu được ghi gần thời gian thực vào ClickHouse để phục vụ dashboard." | Có dữ liệu ở `station_latest`, `station_status_rt`, `alerts_log`, `weather_latest`, `pipeline_metrics` (tăng mỗi 15s), `dim_station`, `station_district`, `station_flow_rt`, `station_flow_hourly_rt`, và `forecast_rt`. |
| | | Mở **Grafana (`:3000`)** → `multimodal_map.json`, `pipeline_monitoring.json`, `system_status.json` (và mở nhanh **Spark Speed UI `:4040`**) | Chỉ vào bản đồ trạm, cảnh báo, độ trễ và throughput của pipeline. | Dashboard real-time hiển thị số liệu & trạng thái trạm. |
| **3:30 – 6:00** | **3. Batch Layer & Airflow** | Kiểm tra các bucket trên SeaweedFS:<br>`docker exec gbfs-airflow python3 -c "import boto3, os; s3=boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'], aws_access_key_id=os.environ['S3_ACCESS_KEY'], aws_secret_access_key=os.environ['S3_SECRET_KEY']); [print(b, len(s3.list_objects_v2(Bucket=b).get('Contents', []))) for b in ['bronze','silver','gold','models']]"` | "Song song với Speed, luồng Batch xử lý theo kiến trúc Medallion **Bronze → Silver → Gold** lưu trên SeaweedFS (S3-compatible)." | Liệt kê số file trong 4 bucket `bronze`, `silver`, `gold`, `models`. |
| | | Mở **Airflow (`:8088`)**, **Unpause** DAG `gbfs_daily_batch_pipeline`. Nếu có lượt chạy treo ở ngày không có dữ liệu, xem mục 3.1 để xử lý. | "Airflow điều phối sensor kiểm tra dữ liệu Bronze, chạy Spark chuyển sang Silver, kiểm tra chất lượng, tổng hợp Gold và nạp vào ClickHouse." | DAG hiển thị không lỗi import; có thể xem Graph view & **Spark Master UI (`:8085`)**. |
| | | Mở **Grafana (`:3000`)** → `batch_fusion.json`, `region_operator_comparison.json` | Giải thích số liệu tổng hợp theo khu vực và so sánh các nhà vận hành. | Dashboard Batch hiển thị dữ liệu lịch sử/tổng hợp. |
| **6:00 – 8:00** | **4. ML Forecasting & Clustering** | Mở DAG `gbfs_nightly_ml_retrain` trên Airflow (`:8088`) và dashboard `ml_forecast_clusters.json` trên Grafana (`:3000`). | Trình bày pipeline `evaluate_forecast_accuracy → retrain_and_register_model → recluster_stations`, quản lý phiên bản model (`v1`..`v15`, `latest`) trên SeaweedFS bucket `models`. | Hiển thị 3 bước pipeline ML & artifact model trên SeaweedFS. |

### Danh sách dashboard Grafana trong repo

- `serving/grafana/dashboards/multimodal_map.json` — Bản đồ trạm đa phương tiện (real-time)
- `serving/grafana/dashboards/pipeline_monitoring.json` — Giám sát throughput/latency pipeline
- `serving/grafana/dashboards/system_status.json` — Trạng thái hệ thống
- `serving/grafana/dashboards/batch_fusion.json` — Kết hợp dữ liệu Batch
- `serving/grafana/dashboards/region_operator_comparison.json` — So sánh khu vực & nhà vận hành
- `serving/grafana/dashboards/ml_forecast_clusters.json` — Dự báo nhu cầu & phân cụm trạm

---

## 3. Các lỗi thường gặp & cách xử lý nhanh

### 3.1. DAG `gbfs_daily_batch_pipeline` cứ treo mãi ở trạng thái `running`

**Nguyên nhân:**
- Task đầu tiên `wait_for_bronze_partition` (`PythonSensor` trong `batch/dags/daily_batch_dag.py`) kiểm tra phân vùng `bronze/station_status/year=YYYY/month=MM/day=DD` mỗi 60 giây, tối đa **3600 giây (1 tiếng)**.
- Khi vừa **Unpause**, Airflow tự chạy lượt theo lịch gần nhất (thường là ngày hôm qua). Nếu ngày đó chưa có dữ liệu trên SeaweedFS, task sẽ nằm ở trạng thái **`up_for_reschedule`**.
- Do DAG đặt `max_active_runs=1`, lượt bị treo sẽ chặn luôn các lượt trigger mới.

**Cách kiểm tra các ngày đang có dữ liệu trong Bronze:**

```bash
docker exec gbfs-airflow python3 -c "import boto3, os; s3=boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'], aws_access_key_id=os.environ['S3_ACCESS_KEY'], aws_secret_access_key=os.environ['S3_SECRET_KEY']); keys=[o['Key'] for o in s3.list_objects_v2(Bucket='bronze', Prefix='station_status/').get('Contents', [])]; print('Total:', len(keys)); print('Days:', sorted(set('/'.join(k.split('/')[:4]) for k in keys)))"
```

**Cách xử lý:**
1. Trên Airflow UI (`http://localhost:8088`), vào `gbfs_daily_batch_pipeline` → bấm vào lượt chạy bị treo → **Mark state → Failed**.
2. Trigger lại đúng ngày đã có dữ liệu Bronze (ví dụ `2026-12-29` hoặc ngày in ra ở lệnh trên):

```bash
docker exec gbfs-airflow airflow dags trigger gbfs_daily_batch_pipeline -e 2026-12-29
```

### 3.2. Chạy `ingestion.polling --once` nhưng Spark Speed & ClickHouse không có dữ liệu

**Nguyên nhân:** Mặc định `ingestion/polling.py` ghi JSONL vào thư mục `./out` thay vì đẩy lên Kafka.

**Cách xử lý:** Luôn truyền thêm `--sink kafka --kafka localhost:9092`:

```bash
./venv/bin/python -m ingestion.polling --once --sink kafka --kafka localhost:9092
```

### 3.3. Lỗi `AirflowDagDuplicatedIdException` (đã sửa)

Trước đây `batch/dags/nightly_ml_retrain_dag.py` import `notify_task_failure` từ `daily_batch_dag.py` làm Airflow nạp trùng `gbfs_daily_batch_pipeline`. Đã tách hàm `notify_task_failure` trực tiếp trong `nightly_ml_retrain_dag.py`.

Lệnh kiểm tra lại lỗi import bất kỳ lúc nào:

```bash
docker exec gbfs-airflow airflow dags list-import-errors
```

Kỳ vọng: `No data found`.

### 3.4. `ml-inference` báo `EndpointConnectionError` hoặc `AttributeError: 'super' object has no attribute 'get_params'`

- **`EndpointConnectionError` lúc mới start (đã sửa trong `docker-compose.yml`):** Trước đây `ml-inference` chỉ đợi `seaweedfs` ở trạng thái `service_started` nên cycle 1 có thể lỗi kết nối cổng `8333` (tự hồi phục ở cycle 2 sau 5 phút). Đã thêm `healthcheck` cho `seaweedfs` (kiểm tra cổng `8333` và `/cluster/status` trên `9333`) và đổi `ml-inference` sang `depends_on: seaweedfs: condition: service_healthy`.
- **`AttributeError: 'super' object has no attribute 'get_params'` trong `lightgbm/sklearn.py`:** Xảy ra nếu lệch phiên bản `lightgbm`/`scikit-learn` giữa `models/latest/model.pkl` đã lưu trong SeaweedFS và image `ml-inference`. Hiện tại `models/latest` (tương ứng `v4`) đã nạp thành công và ghi dữ liệu vào `bigdata.forecast_rt`. Nếu gặp lại lỗi này, hãy retrain model bằng đúng môi trường của container `ml-inference`.

### 3.5. `virtual-station-aggregator` báo `Commit failed: Local: No offset stored`

Cảnh báo bình thường khi chưa có message mới được đẩy vào topic `vehicle.status`.

---

## 4. Phương án dự phòng (Fallback Plan) khi demo live

- **Mất mạng / GBFS API bên ngoài lỗi:** Dùng dữ liệu replay qua `ingestion/replay.py` hoặc giả lập tải bằng `gbfs_simulator/main.py` / `gbfs_simulator/load_test.py`.
- **Job Batch chạy lâu:** Giữ sẵn các phân vùng `bronze` / `silver` / `gold` đã nạp trước trên SeaweedFS để mở dashboard Grafana ngay lập tức.
- **Sự cố máy / container:** Chụp sẵn screenshot hoặc quay video ngắn các màn hình Grafana, Airflow Graph view và Spark UI đang chạy thành công.
