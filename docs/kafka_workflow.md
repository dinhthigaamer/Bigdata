# Kiến Trúc & Luồng Xử Lý Kafka (Kafka Workflow)

Apache Kafka đóng vai trò xương sống truyền tải sự kiện bất đồng bộ (Event Streaming Backbone) giữa các nguồn thu thập dữ liệu (`ingestion/polling.py`, `gbfs_simulator`, `speed/scripts/replay_to_kafka.py`) và hai tầng xử lý tiêu thụ độc lập theo kiến trúc Lambda: **Speed Layer** (Spark Structured Streaming) và **Batch Layer** (`batch/kafka_to_bronze.py`).

---

## 1. Triển khai Cụm Kafka (KRaft Mode)

Dự án sử dụng **Apache Kafka chế độ KRaft** (Kafka Raft Metadata mode — loại bỏ hoàn toàn sự phụ thuộc vào Apache ZooKeeper) với cấu hình single-node broker + controller kết hợp (`KAFKA_PROCESS_ROLES: broker,controller`, `KAFKA_NODE_ID: 1`, `KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093`):

| File cấu hình | Image Kafka | Vai trò |
| :--- | :--- | :--- |
| `docker-compose.yml` (root) | `apache/kafka:4.3.1` | Cụm chính chạy cùng ClickHouse, Spark Speed, Grafana, Airflow. |
| `kafka-docker/docker-compose.yml` | `apache/kafka:4.3.1` | File compose tách riêng chỉ dựng Kafka broker để dev cục bộ. |
| `gbfs_simulator/docker-compose.yml` | `apache/kafka:3.7.0` | Cụm độc lập đi kèm `kafka-init` và `provectuslabs/kafka-ui` (port `8080`) cho simulator. |

### 1.1. Kiến trúc Dual-Listener (`docker-compose.yml`)
- `INTERNAL://0.0.0.0:29092` (`advertised`: `INTERNAL://kafka:29092`): dành cho các container cùng mạng `kafka-docker_default` (`spark-speed`, `kafka-init`, batch containers).
- `EXTERNAL://0.0.0.0:9092` (`advertised`: `EXTERNAL://localhost:9092`): dành cho client chạy trên máy host (`ingestion/polling.py`, `gbfs_simulator/main.py`, `batch/kafka_to_bronze.py` khi chạy local).
- `CONTROLLER://0.0.0.0:9093`: giao tiếp nội bộ KRaft quorum.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`: **Tắt tự động tạo topic** để ép buộc mọi topic phải được khởi tạo tường minh với đúng số partition và `cleanup.policy`.

---

## 2. Cấu trúc Topic, Partition & Retention Policy

Trong repository tồn tại **hai bộ tên topic** do lịch sử phát triển giữa nhánh `common/envelope.py` + `gbfs_simulator/docker-compose.yml` và nhánh `gbfs_simulator/simulator_config.yaml` + `common/README.md`. Script `ingestion/create_topics.sh` (được container `kafka-init` thực thi tự động) đã tạo **cả 10 topic** sau:

| Topic Name | Partitions | `cleanup.policy` | Retention / Config | Vai trò & Nguồn ghi thực tế |
| :--- | :---: | :--- | :--- | :--- |
| `station.status` | 6 | `delete` | `retention.ms` = 7 ngày (`604800000` ms) | Topic mặc định của `StationStatusEnvelope` (`common/envelope.py`) và `batch/config.py`. |
| `gbfs.station_status` | 6 | `delete` | `retention.ms` = 7 ngày | Topic cấu hình trong `gbfs_simulator/simulator_config.yaml` và `common/README.md`. |
| `station.info` | 3 | `compact` | `min.cleanable.dirty.ratio=0.1`, `segment.ms=1d` | Topic mặc định của `StationInfoEnvelope` (`common/envelope.py`). |
| `gbfs.station_information` | 3 | `compact` | `min.cleanable.dirty.ratio=0.1`, `segment.ms=1d` | Topic cấu hình trong `gbfs_simulator/simulator_config.yaml`. |
| `weather` | 3 | `delete` | `retention.ms` = 7 ngày | Topic mặc định của `WeatherEnvelope` (`common/envelope.py`). |
| `weather.open_meteo` | 3 | `delete` | `retention.ms` = 7 ngày | Topic cấu hình trong `gbfs_simulator/simulator_config.yaml`. |
| `vehicle.status` | 6 | `delete` | `retention.ms` = 7 ngày | Xe tự do từ `gbfs_simulator` (`vehicle_status`). |
| `raw.http_response` | 3 | `delete` | `retention.ms` = 7 ngày | Bản sao HTTP thô từ `ingestion/polling.py` (`--raw` / `--raw-only`, `free_bike_status`). |
| `ingestion.dlq` | 1 | `delete` | `retention.ms` = 30 ngày (`2592000000` ms) | Dead Letter Queue mặc định của `DlqEnvelope` (`common/envelope.py`). |
| `dlq` | 1 | `delete` | `retention.ms` = 30 ngày | Dead Letter Queue trong `gbfs_simulator/docker-compose.yml`. |

### Ý nghĩa thiết kế `cleanup.policy`:
- **Log Compaction (`compact`)** cho `station.info` / `gbfs.station_information`: Vì danh mục trạm là dữ liệu chiều (dimension) ít thay đổi, Kafka chỉ cần giữ bản ghi mới nhất cho mỗi message key (mỗi trạm), giúp các consumer mới đọc từ `earliest` nhận được trạng thái danh mục gọn nhất.
- **Time-based Retention (`delete`)** cho `station.status`, `weather`, `raw.http_response`, `ingestion.dlq`: Dữ liệu chuỗi thời gian (time-series) cần giữ lịch sử các snapshot theo thời gian để Speed/Batch xử lý delta và replay; DLQ giữ tới 30 ngày để kỹ sư có thời gian điều tra lỗi.

---

## 3. Chiến lược Partitioning & Định dạng Message Key/Value

### 3.1. Message Key Strategy
Kafka băm (hash) `message key` (mặc định murmur2 trong `librdkafka`) để định tuyến message vào partition cố định:
- **Từ `common/envelope.py`**:
  - `StationStatusEnvelope.key()` & `StationInfoEnvelope.key()`: `"{system_id}:{station_id}"` (ví dụ: `lyft_nyc:66dc292c-...`) $\rightarrow$ đảm bảo **mọi bản tin của cùng một trạm luôn rơi vào đúng 1 partition**, giữ nguyên thứ tự thời gian (ordering guarantee) theo từng trạm.
  - `WeatherEnvelope.key()`: `"{location_id}:{time:%Y%m%dT%H%M}"` (ví dụ: `nyc:20261201T1200`) $\rightarrow$ định danh duy nhất cặp địa điểm & mốc 15 phút (khi có log compaction hoặc deduplication).
  - `RawEnvelope.key()`: `"{system_id}:{feed_name}"` $\rightarrow$ giữ thứ tự snapshot theo từng nguồn & feed.
  - `DlqEnvelope.key()`: `"{system_id}:{original_record_type}"`.
- **Từ `gbfs_simulator`**:
  - Truyền `key` trực tiếp là `station_id` (`st_0000`), `vehicle_id` (`veh_0000`), hoặc `"lat,lon"` (`40.710,-73.993`).

### 3.2. Định dạng Message Value (JSON Envelope)
Mỗi message value là chuỗi JSON UTF-8 serialize từ Pydantic (`r.model_dump_json()`):

```json
{
  "schema_version": "1.0",
  "record_type": "station_status",
  "system_id": "lyft_nyc",
  "source_version": "2.3",
  "source_last_updated": "2026-12-01T12:09:29Z",
  "source_ttl": 60,
  "fetched_at": "2026-12-01T12:10:58Z",
  "payload": {
    "system_id": "lyft_nyc",
    "station_id": "66dc292c-...",
    "snapshot_ts": "2026-12-01T12:09:29Z",
    "last_reported": "2026-12-01T12:08:50Z",
    "num_bikes_available": 19,
    "num_bikes_disabled": 0,
    "num_docks_available": 9,
    "num_docks_disabled": 0,
    "num_ebikes_available": 10,
    "is_installed": true,
    "is_renting": true,
    "is_returning": true,
    "vehicle_types_available": [{"vehicle_type_id": "1", "count": 9}, {"vehicle_type_id": "2", "count": 10}],
    "extra": {},
    "source_version": "2.3",
    "ingest_ts": "2026-12-01T12:10:58Z"
  }
}
```

---

## 4. Kiến trúc Producers & Consumers trong Repository

### 4.1. Producers

| Producer | File | Cấu hình `confluent_kafka.Producer` | Cơ chế gửi & Backpressure |
| :--- | :--- | :--- | :--- |
| **Live Poller** | `ingestion/polling.py` (`KafkaSink`) | `linger.ms=50`, `compression.type=lz4` | Gọi `produce()` + `poll(0)` theo từng record trong batch, sau đó `flush(10)` ở cuối mỗi snapshot. |
| **Simulator** | `gbfs_simulator/simulator/sinks.py` (`KafkaSink`) | `linger.ms=50`, `compression.type=lz4`, `enable.idempotence=True` | Có `on_delivery` callback đếm `delivered`/`failed`; bắt `BufferError` để `poll(0.1)` giải phóng hàng đợi nội bộ khi bắn tốc độ cao. Dùng `AdminClient` tự tạo topic nếu chạy trên cluster riêng. |
| **Test Replayer** | `speed/scripts/replay_to_kafka.py` | `compression.type=lz4` | Bơm các kịch bản test xác định (`test-scenarios`, `delta-alert-scenarios`, `mock-files`) kèm tùy chọn `--live-ingest-ts`. |

### 4.2. Consumers

1. **Speed Layer Consumer (`speed/lib/spark_utils.py: read_kafka_topic()`)**:
   - Dùng **Spark Structured Streaming Kafka SQL connector** (`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`).
   - Không dùng Kafka Consumer Group offset management truyền thống; thay vào đó Spark lưu offset range đã xử lý vào **Spark Checkpoint** (`/checkpoints/job_a_console/.../offsets/` và `commits/`).
   - Dùng `subscribePattern` với `TOPIC_SUBSCRIBE_PATTERNS`:
     - `^(gbfs\.station_status|station\.status)$`
     - `^(gbfs\.station_information|station\.info)$`
     - `^(weather\.open_meteo|weather)$`
   - Đặt `failOnDataLoss="false"` để tránh job bị sập nếu dữ liệu Kafka cũ hết hạn `retention.ms`.
   - Khi khởi động lần đầu (chưa có checkpoint), đọc từ `startingOffsets="earliest"` (cấu hình mặc định trong `speed/jobs/cli.py`).

2. **Batch Layer Consumer (`batch/kafka_to_bronze.py: read_kafka()`)**:
   - Dùng `confluent_kafka.Consumer` với:
     - `group.id`: `gbfs-batch-bronze-writer` (`BATCH_CONSUMER_GROUP`)
     - `auto.offset.reset`: `earliest` (`BATCH_STARTING_OFFSETS`)
     - `enable.auto.commit`: `False`
   - Đọc tối đa 2.000 message hoặc mỗi 60 giây (`flush_sec`), ghi toàn bộ buffer ra Bronze Parquet trước (`flush_to_bronze()`), **sau đó mới gọi `c.commit(asynchronous=False)`** $\rightarrow$ đảm bảo ngữ nghĩa **At-Least-Once Delivery** (nếu crash trước khi commit, lần chạy sau đọc lại từ offset cũ; trùng lặp sẽ được `bronze_to_silver.py` khử).

3. **Demo Consumer (`ingestion/consumer_example.py: read_kafka()`)**:
   - Dùng `group.id="gbfs-demo"`, `enable.auto.commit=False`.
   - **Lưu ý lỗi thiết kế trong file mẫu**: Gọi `c.commit(asynchronous=False)` ở dòng 68 **trước** khi gọi `handle(msg.value())` ở dòng 70. Nếu `handle()` lỗi hoặc crash giữa chừng, offset đã bị commit $\rightarrow$ hành vi **At-Most-Once** (chỉ dùng tham khảo debug).

---

## 5. Sơ đồ Luồng Kafka Pub/Sub (Mermaid)

```mermaid
flowchart LR
    subgraph Producers
        P1["ingestion/polling.py<br/>KafkaSink (lz4, linger=50ms)"]
        P2["gbfs_simulator/main.py<br/>KafkaSink (idempotence=True)"]
        P3["speed/scripts/replay_to_kafka.py<br/>(Test Scenarios)"]
    end

    subgraph Broker["Apache Kafka Broker (KRaft :9092 / :29092)"]
        direction TB
        T1["station.status / gbfs.station_status<br/>(6 partitions, delete 7d)"]
        T2["station.info / gbfs.station_information<br/>(3 partitions, compact)"]
        T3["weather / weather.open_meteo<br/>(3 partitions, delete 7d)"]
        T4["raw.http_response (3p, delete 7d)<br/>vehicle.status (6p, delete 7d)"]
        T5["ingestion.dlq / dlq<br/>(1 partition, delete 30d)"]
    end

    subgraph Consumers
        C1["Spark Speed Layer<br/>(3 Streaming Queries,<br/>Checkpoint Offsets)"]
        C2["Batch Job C (kafka_to_bronze.py)<br/>group=gbfs-batch-bronze-writer<br/>Manual Sync Commit sau Flush"]
        C3["ingestion/consumer_example.py<br/>group=gbfs-demo (Debug)"]
    end

    P1 & P3 --> T1 & T2 & T3
    P1 --> T4 & T5
    P2 --> T1 & T2 & T3 & T4 & T5

    T1 & T2 & T3 -->|subscribePattern Regex| C1
    T1 & T2 & T3 -->|poll + commit after write| C2
    T1 & T2 & T3 --> C3
```
