# Kiến Trúc Hệ Thống (System Architecture)

## 1. Mô hình kiến trúc tổng thể: Lambda + Medallion

Hệ thống được thiết kế theo mô hình **Lambda Architecture** (Kiến trúc Lambda — kết hợp xử lý luồng độ trễ thấp và xử lý lô độ chính xác cao trên cùng một nguồn sự kiện bất biến), kết hợp với **Medallion Architecture** (Kiến trúc Huy chương Bronze / Silver / Gold) ở nhánh Batch:

1. **Data Sources & Ingestion / Simulation Layer**:
   - Thu thập dữ liệu thực từ GBFS API (v2.2, v2.3, v3.0) và Open-Meteo API qua `ingestion/polling.py`.
   - Hoặc sinh dữ liệu tổng hợp (synthetic data) quy mô lớn và kịch bản sự cố qua `gbfs_simulator/main.py`.
   - Mọi bản ghi được bọc trong cấu trúc **Envelope** (`common/envelope.py`) trước khi xuất bản vào Kafka hoặc JSONL.
2. **Message Broker Layer (Apache Kafka - KRaft)**:
   - Đóng vai trò bộ đệm phân tán (distributed commit log), tách rời (decouple) giữa bên sản xuất dữ liệu (Producers) và hai nhánh tiêu thụ độc lập (Batch Consumer Group & Speed Layer Spark Streaming).
3. **Speed Layer (Apache Spark Structured Streaming — Job A)**:
   - Tiêu thụ liên tục từ Kafka với `processingTime` 5 giây (`speed/config.yaml`), khử trùng lặp và lọc dữ liệu trễ bằng Watermark.
   - Duy trì trạng thái từng trạm (`StatefulStationProcessor` + `station_state.json`) để tính `ΔBikes`, lọc xe tải điều phối, phát hiện cảnh báo theo chu kỳ và ghi trực tiếp vào các bảng realtime của ClickHouse.
4. **Batch Layer (PyArrow / Pandas / Spark + SeaweedFS S3 + Airflow)**:
   - **Bronze**: `batch/kafka_to_bronze.py` đọc Kafka (consumer group `gbfs-batch-bronze-writer`) hoặc file JSONL, lưu nguyên vẹn `raw_envelope` dưới dạng Parquet nén Snappy phân vùng theo giờ (`year=/month=/day=/hour=`).
   - **Silver**: `batch/bronze_to_silver.py` parse lại từ Bronze bằng `common.envelope.parse_envelope`, chuẩn hóa UTC, đẩy bản ghi lỗi sang `silver/quarantine/`, khử trùng lặp và ghi `silver/<dataset>/date=YYYY-MM-DD/data.parquet`.
   - **Gold**: `batch/data_quality.py` tạo báo cáo chất lượng dữ liệu hằng ngày tại `gold/dq_reports/date=YYYY-MM-DD/`. *(Lưu ý: Luồng tổng hợp `station_hourly` / `station_profile_24h` và nạp sang bảng batch của ClickHouse hiện mới có DDL và thư mục, chưa có code thực thi).*
   - **Orchestration**: Apache Airflow (`gbfs_daily_batch_pipeline`) lập lịch chạy hằng ngày lúc 00:15 UTC.
5. **Serving & Monitoring Layer (ClickHouse + Grafana + Telegram)**:
   - ClickHouse 24.8 lưu trữ bảng phục vụ truy vấn độ trễ thấp bằng `ReplacingMergeTree` và `MergeTree`.
   - Grafana 11.2.0 kết nối trực tiếp tới ClickHouse qua HTTP (cổng 8123) để vẽ Dashboard và thực thi Alert Rules gửi về Telegram.

---

## 2. Sơ đồ Kiến trúc Hệ thống (Mermaid)

```mermaid
flowchart LR
    subgraph Sources["1. Nguồn dữ liệu & Thu thập (Ingestion / Simulation)"]
        GBFS["GBFS Public APIs<br/>(v2.2, v2.3, v3.0)"]
        METEO["Open-Meteo API<br/>(minutely_15)"]
        POLL["ingestion/polling.py<br/>(ThreadPoolExecutor)"]
        SIM["gbfs_simulator/main.py<br/>(Poisson + TokenBucket)"]
        GBFS --> POLL
        METEO --> POLL
    end

    subgraph Kafka["2. Message Broker (Apache Kafka 4.3.1 KRaft)"]
        T_ST["station.status /<br/>gbfs.station_status"]
        T_IN["station.info /<br/>gbfs.station_information"]
        T_WT["weather /<br/>weather.open_meteo"]
        T_RAW["raw.http_response"]
        T_DLQ["ingestion.dlq / dlq"]
    end

    POLL -->|KafkaSink| T_ST
    POLL -->|KafkaSink| T_IN
    POLL -->|KafkaSink| T_WT
    POLL -->|--raw / --raw-only| T_RAW
    POLL -->|Parse/Validation Error| T_DLQ

    SIM -->|RawEnvelope| T_ST
    SIM -->|RawEnvelope| T_IN
    SIM -->|RawEnvelope| T_WT
    SIM -->|DlqEnvelope| T_DLQ

    subgraph Speed["3. Speed Layer (Spark 3.5.3 Structured Streaming)"]
        SP_IN["info_stream.py"]
        SP_WT["weather_stream.py"]
        SP_ST["status_stream.py"]
        PROC["StatefulStationProcessor<br/>(ΔBikes, Rebalance Filter, Alerts)<br/>+ station_state.json"]
        CH_SINK["ClickHouseSink<br/>(+ LatencyStats)"]
        SP_IN --> PROC
        SP_WT --> PROC
        SP_ST --> PROC
        PROC --> CH_SINK
    end

    T_IN -->|subscribePattern| SP_IN
    T_WT -->|subscribePattern| SP_WT
    T_ST -->|subscribePattern| SP_ST

    subgraph Batch["4. Batch Layer (Airflow 2.9.2 + SeaweedFS/Local + PyArrow)"]
        K2B["batch/kafka_to_bronze.py<br/>(Job C)"]
        BRONZE[("Bronze Parquet<br/>year/month/day/hour")]
        B2S["batch/bronze_to_silver.py"]
        SILVER[("Silver Parquet<br/>date=YYYY-MM-DD")]
        QUAR[("Silver Quarantine<br/>date=YYYY-MM-DD")]
        DQ["batch/data_quality.py"]
        GOLD_DQ[("Gold DQ Reports<br/>report.json + summary.parquet")]
        AF["Airflow DAG<br/>gbfs_daily_batch_pipeline"]

        K2B --> BRONZE
        BRONZE --> B2S
        B2S --> SILVER
        B2S --> QUAR
        BRONZE & SILVER --> DQ
        DQ --> GOLD_DQ
        AF -.->|Sensor & BashOperator| B2S
        AF -.->|BashOperator| DQ
    end

    T_ST & T_IN & T_WT --> K2B

    subgraph Serving["5. Serving & Monitoring (ClickHouse 24.8 + Grafana 11.2)"]
        CH_RT[("ClickHouse bigdata.* (Realtime)<br/>dim_station, station_latest,<br/>station_status_rt, station_flow_rt,<br/>alerts_log, weather_latest")]
        CH_PL[("ClickHouse (DDL sẵn - Chưa có Writer)<br/>station_flow_batch, batch_watermark,<br/>forecast_rt, station_cluster_batch, model_metrics")]
        GRAF["Grafana 11.2.0<br/>(3 Dashboards + 3 Alert Rules)"]
        TG["Telegram Bot API"]

        CH_SINK -->|HTTP :8123| CH_RT
        CH_RT -->|grafana-clickhouse-datasource| GRAF
        GRAF -->|Webhook/Bot| TG
        AF -.->|notify_task_failure| TG
    end

    style CH_PL stroke-dasharray: 5 5
```

---

## 3. Kiến trúc triển khai Docker & Mạng (`docker-compose.yml`)

Hệ thống có một file `docker-compose.yml` tổng hợp tại thư mục gốc (và các file riêng trong `batch/`, `speed/`, `kafka-docker/`, `gbfs_simulator/` phục vụ chạy tách từng module).

### 3.1. Danh sách Service trong `docker-compose.yml` gốc

| Service | Container Name | Image / Build | Cổng (Host:Container) | Vai trò & Phụ thuộc (`depends_on`) |
| :--- | :--- | :--- | :--- | :--- |
| `kafka` | `kafka` | `apache/kafka:4.3.1` | `9092:9092` | Broker + Controller KRaft single-node (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`). |
| `kafka-init` | `kafka-init` | `apache/kafka:4.3.1` | - | Chạy 1 lần `ingestion/create_topics.sh` sau khi `kafka` healthy. |
| `clickhouse` | `clickhouse` | `clickhouse/clickhouse-server:24.8` | `8123:8123`, `9000:9000` | OLAP Server, mount `./serving/clickhouse/init` vào `/docker-entrypoint-initdb.d`. |
| `serving-init` | `serving-init` | `serving/dockerfile` | - | Chờ `clickhouse` healthy $\rightarrow$ chạy `ch_writer.py` (áp DDL) & `load_dim_station.py`. |
| `spark-speed` | `spark-speed` | `speed/Dockerfile` | `4040:4040` | Chờ `kafka`, `kafka-init`, `serving-init` $\rightarrow$ chạy `speed.jobs.job_a_console`. |
| `grafana` | `grafana` | `grafana/grafana:11.2.0` | `3000:3000` | Chờ `clickhouse` & `serving-init` $\rightarrow$ cài `grafana-clickhouse-datasource`, nạp provisioning. |
| `seaweedfs` | `gbfs-seaweedfs` | `chrislusf/seaweedfs:3.71` | `8333:8333`, `9333:9333`, `8080:8080` | Object Storage S3 API (`:8333`). |
| `spark-master` | `gbfs-spark-master` | `apache/spark:3.5.1-scala2.12-java17-python3-ubuntu` | `8085:8080`, `7077:7077` | Spark Master cho Batch Layer. |
| `spark-worker` | `gbfs-spark-worker` | `apache/spark:3.5.1-...` | - | 2 cores, 2GB RAM kết nối `spark://spark-master:7077`. |
| `airflow` | `gbfs-airflow` | `apache/airflow:2.9.2-python3.11` | `8088:8080` | Airflow standalone (`SequentialExecutor`), chờ `seaweedfs`. |

> **Lưu ý kỹ thuật từ phân tích `docker-compose.yml` gốc vs `batch/docker-compose.yml`:**
> Trong `docker-compose.yml` gốc, các service `seaweedfs`, `spark-master`, `spark-worker`, `airflow` được copy từ cấu hình cũ nên vẫn để `S3_ENDPOINT: ${S3_ENDPOINT:-http://minio:9000}`, volume `../:/opt/workspace`, `./dags:/opt/airflow/dags` và không khai báo `networks: [kafka-docker_default]` cũng như thiếu `seaweedfs-init`. Trong khi đó, file `batch/docker-compose.yml` đã sửa đúng thành `http://seaweedfs:8333`, thêm `seaweedfs-init` tạo 4 bucket (`bronze`, `silver`, `gold`, `checkpoints`) và chạy lệnh `server -dir=/data -ip=seaweedfs -ip.bind=0.0.0.0 -filer -s3 -s3.port=8333 -s3.config=/etc/seaweedfs/s3.json`. Khi chạy Batch với Docker, cần dùng `batch/docker-compose.yml` (hoặc đồng bộ lại cấu hình đó).

### 3.2. Mô hình Dual-Listener của Kafka

Để vừa hỗ trợ ứng dụng Python chạy trên máy host (như `ingestion/polling.py` hoặc `gbfs_simulator/main.py`) vừa hỗ trợ các container nội bộ (như `spark-speed`), Kafka được cấu hình 2 listener tách biệt:
- `INTERNAL://0.0.0.0:29092` quảng bá `INTERNAL://kafka:29092`: dùng cho giao tiếp giữa các container trong mạng `kafka-docker_default`.
- `EXTERNAL://0.0.0.0:9092` quảng bá `EXTERNAL://localhost:9092`: dùng cho client chạy trực tiếp trên host.
- `CONTROLLER://0.0.0.0:9093`: giao tiếp nội bộ KRaft quorum.

---

## 4. Các quyết định thiết kế kiến trúc quan trọng

1. **Canonical Envelope Pattern (`common/envelope.py`)**:
   - Thay vì để tầng Speed và Batch phải viết logic riêng cho từng phiên bản GBFS (2.2, 2.3, 3.0) hay từng nhà cung cấp (Lyft, Bird, Lime, Veo, Bixi), tầng Ingestion chuẩn hóa toàn bộ payload và bọc vào `EnvelopeBase` kèm `schema_version = "1.0"`, `record_type` làm discriminator, và metadata nguồn (`source_version`, `source_last_updated`, `source_ttl`, `fetched_at`).
   - Khi có thay đổi không tương thích ngược (breaking change), chỉ cần tăng major version của `SCHEMA_VERSION`; cả `common.envelope.parse_envelope()` lẫn `speed/lib/transforms.py:_parse_envelope_base()` đều tự động lọc bỏ bản ghi sai major version.
2. **Tương thích ngược Dual-Topic trong Speed Layer**:
   - Do nhánh `ingestion/` và nhánh `gbfs_simulator/` sử dụng 2 bộ tên topic khác nhau (`station.status` vs `gbfs.station_status`), `speed/lib/spark_utils.py` sử dụng `TOPIC_SUBSCRIBE_PATTERNS` với `subscribePattern` (regex) để đọc đồng thời cả hai bộ topic mà không cần sửa code khi chuyển nguồn dữ liệu.
3. **Dual-Storage Backend (`local` vs `s3a`) trong Batch Layer**:
   - Thông qua `batch/config.py` (`StorageLayout`) và `batch/storage.py` (`resolve_pyarrow_fs_and_path()`, `resolve_spark_uri()`), toàn bộ pipeline Batch có thể chạy hoàn toàn cục bộ trên `./data` (`STORAGE_BACKEND=local`) để phát triển/kiểm thử nhanh hoặc chạy với Object Storage SeaweedFS (`STORAGE_BACKEND=s3a`).
4. **Phân tách Stateful Logic ra khỏi Spark JVM trong Speed Layer**:
   - Thay vì dùng `flatMapGroupsWithState` phức tạp trên PySpark (vốn gặp hạn chế về hiệu năng serialization Python-JVM trong Spark 3.x), `speed/jobs/status_stream.py` dùng `foreachBatch` kết hợp `batch_df.collect()` để chuyển micro-batch về Driver và xử lý trong `StatefulStationProcessor` thuần Python (có `threading.Lock`, lưu state ra `station_state.json`). Thiết kế này phù hợp với quy mô dữ liệu vài nghìn trạm mỗi chu kỳ 5s và giúp dễ dàng kiểm soát logic nghiệp vụ phức tạp (3-tier delta filter + 4 loại alert + cooldown + batch-level disconnected scan), tuy nhiên cần lưu ý giới hạn bộ nhớ Driver nếu số lượng bản ghi mỗi micro-batch tăng lên hàng triệu dòng.
