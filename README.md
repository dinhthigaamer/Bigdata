# Hướng Dẫn Khởi Tạo và Chạy Các Component

Tài liệu hướng dẫn khởi tạo và vận hành các dịch vụ được định nghĩa trong [docker-compose.yml](docker-compose.yml).

---

## Bước 1: Chuẩn bị môi trường (`.env` & External Volume)

### 1.1. Cấu hình file `.env`

Tại thư mục gốc dự án, đảm bảo file `.env` đã khai báo đầy đủ các biến bắt buộc cho Grafana:

```env
TELEGRAM_BOT_TOKEN=<your_telegram_bot_token>
TELEGRAM_CHAT_ID=<your_telegram_chat_id>
```

*(Các biến khác như `CH_USER`, `CH_PASSWORD`, `GF_USER`, `GF_PASSWORD`, `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `STORAGE_BACKEND`, `KAFKA_BOOTSTRAP_SERVERS`, `DOCKER_NETWORK` đều đã có giá trị mặc định trong `docker-compose.yml` và có thể ghi đè trong `.env` nếu cần.)*

### 1.2. Tạo volume cho SeaweedFS

Trong `docker-compose.yml`, volume `seaweedfs_data` được khai báo là `external: true` với tên `btl_bigdata_seaweedfs_data`. Nếu volume chưa tồn tại, cần tạo trước khi khởi chạy `seaweedfs` hoặc toàn bộ stack:

```bash
docker volume create btl_bigdata_seaweedfs_data
```

---

## Bước 2: Khởi tạo SeaweedFS riêng

SeaweedFS (`chrislusf/seaweedfs:3.71`, container `gbfs-seaweedfs`) đóng vai trò Object Storage tương thích S3 cho tầng Batch (`spark-master`, `spark-worker`, `airflow`) và `ml-inference`. Cấu hình tài khoản S3 mặc định nằm tại [batch/s3.json](batch/s3.json) (`minioadmin` / `minioadmin123`).

Để khởi tạo và chạy riêng `seaweedfs`:

```bash
# 1. Tạo volume nếu chưa có
docker volume create btl_bigdata_seaweedfs_data

# 2. Khởi chạy riêng container seaweedfs
docker compose up -d seaweedfs
```

Kiểm tra trạng thái và log của SeaweedFS:

```bash
docker compose ps seaweedfs
docker compose logs -f seaweedfs
```

Các cổng được mở trên máy host:
- **S3 API:** `http://localhost:8333` (dùng `S3_ENDPOINT=http://localhost:8333` khi chạy script từ host; bên trong Docker network dùng `http://seaweedfs:8333`)
- **Master:** `http://localhost:9333`
- **Volume:** `http://localhost:8080`

---

## Bước 3: Khởi tạo toàn bộ hệ thống hoặc từng nhóm component

### Cách 1: Khởi chạy toàn bộ hệ thống

Tại thư mục gốc dự án, chạy lệnh:

```bash
docker compose up -d --build
```

**Quy trình tự động diễn ra khi khởi chạy:**

1. **`kafka`** và **`clickhouse`** khởi động và kiểm tra trạng thái sẵn sàng (`healthcheck`).
2. **`kafka-init`** chạy script [ingestion/create_topics.sh](ingestion/create_topics.sh) để tạo sẵn các Kafka topics rồi thoát (`Exited 0`).
3. **`serving-init`** chạy các migration/DDL trong `serving/clickhouse/migrations`, `serving/clickhouse/init` và nạp dữ liệu `dim_station` rồi thoát (`Exited 0`).
4. Sau khi `kafka-init` và `serving-init` hoàn tất:
   - **`spark-speed`** và **`virtual-station-aggregator`** (tầng Speed) tự động khởi chạy.
   - **`serving-metrics`** thu thập chỉ số Kafka/Speed đẩy vào `pipeline_metrics`.
   - **`grafana`** khởi chạy với datasource ClickHouse và dashboard cấu hình sẵn.
   - **`ml-inference`** khởi chạy (chờ `serving-init` hoàn tất và `seaweedfs` chạy) để dự báo 5 phút/lần vào `bigdata.forecast_rt`.
5. **`seaweedfs`** khởi chạy và phục vụ cho **`spark-master`**, **`spark-worker`**, **`airflow`**.

### Cách 2: Khởi tạo riêng từng nhóm component

Nếu chỉ cần bật một phần hệ thống, có thể chạy theo từng nhóm dịch vụ (Docker Compose sẽ tự khởi động các dependency tương ứng):

- **Kafka & khởi tạo topics:**
  ```bash
  docker compose up -d kafka kafka-init
  ```
- **ClickHouse, Serving Init, Metrics & Grafana:**
  ```bash
  docker compose up -d --build clickhouse serving-init serving-metrics grafana
  ```
- **Tầng Speed (Spark Speed & Virtual Station Aggregator):**
  ```bash
  docker compose up -d --build spark-speed virtual-station-aggregator
  ```
- **Tầng Batch (SeaweedFS, Spark Master/Worker, Airflow):**
  ```bash
  docker compose up -d seaweedfs spark-master spark-worker airflow
  ```
- **Tầng ML Inference:**
  ```bash
  docker compose up -d --build ml-inference
  ```

---

## Bước 4: Kiểm tra trạng thái các container

```bash
docker compose ps -a
```

* **Trạng thái chuẩn:**
  * Các container chạy nền (`kafka`, `clickhouse`, `serving-metrics`, `spark-speed`, `virtual-station-aggregator`, `grafana`, `seaweedfs` / `gbfs-seaweedfs`, `spark-master` / `gbfs-spark-master`, `spark-worker` / `gbfs-spark-worker`, `airflow` / `gbfs-airflow`, `ml-inference`) ở trạng thái `Up` (trong đó `kafka` và `clickhouse` hiển thị `healthy`).
  * Các container khởi tạo 1 lần (`kafka-init`, `serving-init`) hiển thị `Exited (0)`.

---

## Bước 5: Truy cập giao diện và cổng dịch vụ

| Dịch vụ | Địa chỉ / Cổng | Ghi chú |
| :--- | :--- | :--- |
| **Grafana** | `http://localhost:3000` | Tài khoản mặc định: `admin` / `admin` (dashboard mặc định kết nối sẵn ClickHouse) |
| **Airflow Web UI** | `http://localhost:8088` | Airflow standalone, DAGs tại `batch/dags` |
| **Spark Master UI** | `http://localhost:8085` | Spark Master RPC tại cổng `7077` |
| **Spark Speed UI** | `http://localhost:4040` | Giao diện theo dõi job `job_a_console` |
| **SeaweedFS** | `http://localhost:8333` (S3) | Master: `9333`, Volume: `8080`, credential trong `batch/s3.json` |
| **ClickHouse** | `http://localhost:8123` (HTTP) | Native port: `9000`, mặc định DB `bigdata`, user `bigdata` / `bigdata123` |
| **Kafka** | `localhost:9092` | External listener cho client trên máy host |
