# Tổng Quan Dự Án: Hệ Thống Giám Sát Dữ Liệu Lớn Xe Đạp Công Cộng (GBFS Bike Sharing Monitoring System)

## 1. Giới thiệu bài toán và mục tiêu

Dự án xây dựng một hệ thống xử lý dữ liệu lớn (Big Data Processing System) theo mô hình **Lambda Architecture** kết hợp **Medallion Architecture** nhằm thu thập, chuẩn hóa, lưu trữ, phân tích thời gian thực (real-time), xử lý theo lô (batch processing) và trực quan hóa dữ liệu vận hành của các hệ thống xe đạp công cộng chuẩn **GBFS (General Bikeshare Feed Specification)** kết hợp với dữ liệu thời tiết từ **Open-Meteo**.

Hệ thống giải quyết các bài toán nghiệp vụ cốt lõi:
- **Thu thập dữ liệu đa nguồn và đa phiên bản**: Hỗ trợ đồng thời chuẩn GBFS v2.2, v2.3 và v3.0 (từ nhiều nhà cung cấp như Lyft/Citi Bike NYC, Bird, Lime, Veo, Bixi Montréal) cùng dữ liệu thời tiết độ phân giải 15 phút (`minutely_15`) từ Open-Meteo, đồng thời cung cấp bộ **GBFS Simulator** để giả lập tải lớn và các kịch bản sự cố.
- **Giám sát trạng thái trạm theo thời gian thực (Speed Layer)**: Theo dõi số lượng xe khả dụng (`num_bikes_available`), chỗ trống (`num_docks_available`), xe điện (`num_ebikes_available`), tính toán biến thiên dòng xe (`ΔBikes`), lọc nhiễu xe tải điều phối (rebalance truck filtering), và phát hiện 4 loại cảnh báo (`EMPTY`, `FULL`, `DISCONNECTED`, `LOW_BATTERY`).
- **Lưu trữ dữ liệu thô & làm sạch theo ngày (Batch Layer)**: Lưu trữ nguyên bản dữ liệu dưới dạng Parquet phân vùng theo thời gian (Bronze), chuẩn hóa & khử trùng lặp sang tầng Silver, cách ly dữ liệu lỗi (Quarantine), và tạo báo cáo chất lượng dữ liệu hằng ngày (Data Quality Reports) dưới sự điều phối của Apache Airflow.
- **Phục vụ truy vấn & trực quan hóa (Serving & Monitoring Layer)**: Lưu trữ tối ưu trên ClickHouse (hệ quản trị cơ sở dữ liệu dạng cột — Columnar OLAP Database), hiển thị bản đồ và biểu đồ thời gian thực trên Grafana, và gửi cảnh báo tự động qua Telegram.

---

## 2. Cấu trúc thư mục toàn Repository

```text
btl_bigdata/
├── docker-compose.yml              # Orchestration chính: Kafka, ClickHouse, Spark Speed, Grafana, SeaweedFS, Spark Master/Worker, Airflow
├── .env                            # Biến môi trường dùng chung (Docker network, Kafka, ClickHouse, Grafana, Telegram)
├── requirements.txt                # Thư viện Python cho Speed Layer & chung (confluent-kafka, clickhouse-connect, pydantic, pandas, pyarrow...)
├── README.md                       # Hướng dẫn khởi chạy hệ thống qua Docker Compose
├── common/                         # Schema dùng chung (Pydantic v2) & Envelope contract
│   ├── envelope.py                 # EnvelopeBase, RawEnvelope, GbfsEnvelope, StationStatusEnvelope, StationInfoEnvelope, WeatherEnvelope, DlqEnvelope
│   ├── schemas/                    # StationInfo, StationStatus, WeatherMessage (free_bike_status.py hiện đang rỗng)
│   └── utils/                      # Script kiểm thử API đơn lẻ & schema tham khảo GBFS 2.2/2.3
├── ingestion/                      # Tầng thu thập dữ liệu từ GBFS API thực tế & Open-Meteo
│   ├── polling.py                  # Multi-threaded poller (ThreadPoolExecutor), hỗ trợ --sink file|kafka, --raw, --raw-only
│   ├── replay.py                   # Bộ phát lại dữ liệu raw JSONL trộn theo thời gian (heapq)
│   ├── consumer_example.py         # Consumer mẫu đọc và validate envelope từ Kafka hoặc JSONL
│   ├── const.py                    # Danh sách các hệ thống GBFS (SYSTEMS)
│   └── create_topics.sh            # Script tạo 10 Kafka topics với cấu hình retention/compaction
├── gbfs_simulator/                 # Bộ mô phỏng GBFS tải cao + Prototype GBFS Poller + Kafka stack độc lập
│   ├── main.py                     # Entry point chạy mô phỏng (CLI tương tác: storm, truck, outage, status, quit)
│   ├── gbfs_prototype.py           # Prototype gọi feed GBFS thật chuẩn hóa theo JSON Schema
│   ├── simulator_config.yaml       # Cấu hình mô phỏng (2000 trạm, 150 xe tự do, Poisson 2 đỉnh, Token Bucket, kịch bản)
│   ├── docker-compose.yml          # Kafka 3.7.0 + kafka-init (5 topic) + Kafka UI độc lập cho simulator
│   ├── schemas/                    # 5 JSON Schema Draft 2020-12 (*.v1.json)
│   ├── simulator/                  # Các module mô phỏng: engine, demand, stations, vehicles, weather, scenarios, token_bucket, schema, publisher, sinks, gbfs_client
│   └── tests/                      # Unit tests (pytest) cho simulator, token bucket, schema, gbfs_client
├── kafka-docker/                   # Docker Compose riêng chỉ chạy Kafka KRaft 4.3.1 single-node
├── batch/                          # Tầng xử lý theo lô (Medallion: Bronze -> Silver -> Gold DQ)
│   ├── config.py                   # Cấu hình trung tâm (S3Config, StorageLayout, KafkaConfig, ngưỡng nghiệp vụ)
│   ├── storage.py                  # Abstraction tầng lưu trữ (LocalFileSystem / S3A SeaweedFS) & SparkSession builder
│   ├── kafka_to_bronze.py          # Job C: Kafka/JSONL -> Bronze Parquet (year/month/day/hour)
│   ├── bronze_to_silver.py         # Chuẩn hóa, khử trùng lặp -> Silver Parquet (date=) & Quarantine
│   ├── data_quality.py             # Tạo báo cáo chất lượng dữ liệu hằng ngày -> Gold dq_reports (JSON + Parquet)
│   ├── dags/daily_batch_dag.py     # DAG Airflow gbfs_daily_batch_pipeline (00:15 UTC hằng ngày)
│   ├── docker-compose.yml          # Stack riêng cho Batch: SeaweedFS 3.71, Spark 3.5.1 Master/Worker, Airflow 2.9.2
│   ├── s3.json                     # Credentials cho SeaweedFS S3 API
│   └── tests/test_batch_pipeline.py# Unit & integration tests cho Batch Layer
├── speed/                          # Tầng xử lý luồng thời gian thực (Spark Structured Streaming - Job A)
│   ├── config.yaml                 # Cấu hình streaming (watermark, trigger), delta, alerts, storage
│   ├── Dockerfile & docker-compose.yml # Container Spark 3.5.3 + Python 3.11 + Kafka SQL connector
│   ├── jobs/                       # Entry point & 3 luồng stream: job_a_console.py, cli.py, status_stream.py, info_stream.py, weather_stream.py
│   ├── lib/                        # config.py, schemas.py, spark_utils.py, transforms.py, processor.py, sinks.py
│   ├── scripts/replay_to_kafka.py  # Công cụ bơm kịch bản test (test-scenarios, delta-alert-scenarios, mock-files) vào Kafka
│   └── logs/alerts_log.jsonl       # Log cảnh báo dạng JSONL do StatefulStationProcessor xuất ra
├── serving/                        # Tầng phục vụ (ClickHouse) & Giám sát (Grafana)
│   ├── clickhouse/init/            # DDL SQL: 001_database.sql, 010_realtime.sql, 020_batch.sql, 030_ml.sql
│   ├── libs/ch_writer/ch_writer.py # Thư viện ClickHouseWriter dùng chung (bootstrap, mock, batch/ML dự kiến)
│   ├── boostrap/                   # load_dim_station.py (nạp dim_station từ out/), reset_db.py
│   ├── grafana/                    # Provisioning (datasources, dashboards, alerting rules/contactpoints/policies) & 3 file dashboards JSON
│   ├── dockerfile                  # Image phục vụ container serving-init
│   └── tests/mock_bikeshare.py     # Công cụ sinh dữ liệu giả lập đầy đủ 6 bảng realtime trong ClickHouse để test Grafana
├── data/                           # Dữ liệu cục bộ: raw/, bronze/, silver/, gold/, checkpoints/
├── out/                            # Dữ liệu JSONL mẫu/thu thập được theo từng feed & system_id
└── clickhouse/, grafana/, dags/, create-topics.sh # Thư mục rỗng (placeholder ở root; cấu hình thực tế nằm trong serving/, batch/, ingestion/)
```

---

## 3. Phân công trách nhiệm các Module chính

| Module | Đường dẫn | Trách nhiệm chính |
| :--- | :--- | :--- |
| **Common** | `common/` | Định nghĩa data contract chuẩn hóa (`StationInfo`, `StationStatus`, `WeatherMessage`), lớp bọc `EnvelopeBase` và hàm `parse_envelope()` giúp tách biệt nguồn dữ liệu khỏi tầng xử lý phía sau. |
| **Ingestion** | `ingestion/` | Poll định kỳ API GBFS & Open-Meteo đa luồng, chống gửi trùng theo `last_updated`, lưu raw HTTP response để replay, đẩy bản ghi chuẩn hóa hoặc lỗi (`DlqEnvelope`) ra JSONL hoặc Kafka. |
| **GBFS Simulator** | `gbfs_simulator/` | Sinh dữ liệu giả lập quy mô lớn (mặc định 2.000 trạm + 150 xe tự do) theo phân phối Poisson không thuần nhất, giới hạn tốc độ bằng `TokenBucket`, giả lập sự cố (`Storm`, `Truck`, `Outage`), kiểm định bằng JSON Schema Draft 2020-12. |
| **Kafka** | `docker-compose.yml`, `ingestion/create_topics.sh` | Message broker trung tâm chạy chế độ KRaft (không cần ZooKeeper), phân chia topic theo domain (`station.status`, `station.info`, `weather`, `raw.http_response`, `ingestion.dlq`, v.v.) và giữ thứ tự theo key. |
| **Batch Layer** | `batch/` | Thu thập dữ liệu từ Kafka/JSONL xuống Bronze Parquet (`kafka_to_bronze.py`), làm sạch & khử trùng lặp sang Silver + Quarantine (`bronze_to_silver.py`), kiểm tra chất lượng dữ liệu hằng ngày (`data_quality.py`) dưới sự điều phối của Airflow (`daily_batch_dag.py`). |
| **Speed Layer** | `speed/` | Đọc đồng thời 3 luồng Kafka bằng Spark Structured Streaming (`job_a_console.py`), áp dụng Watermark & `dropDuplicates`, xử lý stateful theo từng trạm (`StatefulStationProcessor`) để tính `ΔBikes`, lọc xe tải điều phối 3 tầng, phát cảnh báo và ghi xuống ClickHouse (`ClickHouseSink`). |
| **Serving Layer** | `serving/clickhouse/`, `serving/libs/`, `serving/boostrap/` | Định nghĩa DDL database `bigdata` trên ClickHouse (`ReplacingMergeTree`, `MergeTree`), tự động khởi tạo bảng và nạp dữ liệu danh mục trạm (`dim_station`) khi khởi động hệ thống. |
| **Monitoring** | `serving/grafana/` | Kết nối datasource ClickHouse, hiển thị 3 dashboard trực quan (`my-dashboard.json`, `system_status.json`, `trang_thai.json`) và chạy 3 alert rule tự động gửi thông báo qua Telegram Bot. |

---

## 4. Các Entry Points của Hệ thống

Dưới đây là toàn bộ các điểm khởi chạy (application entry points) được xác nhận trực tiếp từ mã nguồn:

| Thành phần | Lệnh / File Entry Point | Chức năng |
| :--- | :--- | :--- |
| **Toàn hệ thống Docker** | `docker compose up -d --build` (dùng `docker-compose.yml`) | Khởi động `kafka`, `kafka-init`, `clickhouse`, `serving-init`, `spark-speed`, `grafana`, `seaweedfs`, `spark-master`, `spark-worker`, `airflow`. |
| **Live Poller** | `python -m ingestion.polling [--sink kafka\|file] [--raw] [--raw-only] [--once]` | Poll GBFS & Open-Meteo đa luồng. |
| **Raw Replay (JSONL)** | `python -m ingestion.replay` | Đọc và trộn theo thứ tự `fetched_at` từ file raw JSONL (hiện hardcode path trong `main()`). |
| **Demo Consumer** | `python -m ingestion.consumer_example [--file ... \| --kafka ...]` | Đọc thử envelope từ file hoặc Kafka. |
| **GBFS Simulator** | `python -m gbfs_simulator.main [--dry-run] [--scenario ...]` | Chạy giả lập thời gian thực đẩy vào Kafka. |
| **GBFS Prototype** | `python gbfs_simulator/gbfs_prototype.py [--url ...] [--once]` | Prototype gọi 1 feed GBFS thật chuẩn hóa theo JSON Schema. |
| **Batch Job C (Bronze)** | `python -m batch.kafka_to_bronze [--kafka ... \| --file ...]` | Đọc Kafka/JSONL ghi Bronze Parquet. |
| **Batch Silver** | `python -m batch.bronze_to_silver [--dataset ...] [--date YYYY-MM-DD]` | Làm sạch, khử trùng lặp Bronze $\rightarrow$ Silver & Quarantine. |
| **Batch Data Quality** | `python -m batch.data_quality [--date YYYY-MM-DD]` | Sinh báo cáo chất lượng `report.json` và `summary.parquet` ở Gold. |
| **Airflow DAG** | `batch/dags/daily_batch_dag.py` (`dag_id="gbfs_daily_batch_pipeline"`) | Lập lịch hằng ngày `15 0 * * *` UTC: Sensor $\rightarrow$ Silver $\rightarrow$ DQ Report. |
| **Storage Healthcheck** | `python -m batch.storage --verify [--engine pyarrow\|spark]` | Kiểm thử đọc/ghi Parquet trên Local hoặc S3A. |
| **Speed Layer (Job A)** | `python -m speed.jobs.job_a_console [--kafka ...] [--sink ...]` | Chạy 3 Spark Structured Streaming queries (`status`, `info`, `weather`). |
| **Speed Replay Test** | `python -m speed.scripts.replay_to_kafka --mode delta-alert-scenarios` | Bơm kịch bản test watermark, dedup, ΔBikes, alert vào Kafka. |
| **Serving DDL Init** | `python -m serving.libs.ch_writer.ch_writer serving/clickhouse/init` | Áp toàn bộ file `.sql` DDL vào ClickHouse. |
| **Load Dim Station** | `python -m serving.boostrap.load_dim_station` | Nạp dữ liệu tĩnh ban đầu từ `./out/gbfs.station_information.citi-bike-nyc.jsonl` vào `dim_station`. |
| **Reset ClickHouse DB** | `python -m serving.boostrap.reset_db [--all-tables \| --tables ...]` | Drop bảng/DB và chạy lại DDL. |
| **Mock ClickHouse Data** | `python -m serving.tests.mock_bikeshare` | Sinh dữ liệu mô phỏng trực tiếp vào 6 bảng ClickHouse để kiểm thử Grafana. |

---

## 5. Stack Công nghệ và Vai trò thực tế

| Công nghệ | Phiên bản trong repo | Vai trò thực tế trong mã nguồn |
| :--- | :--- | :--- |
| **Python** | `3.11` (`python:3.11.10-slim-bookworm`, Airflow `python3.11`) | Ngôn ngữ triển khai chính cho toàn bộ các tầng. |
| **Pydantic** | `2.14.3` | Validate và serialize schema dữ liệu chuẩn hóa (`common/schemas/*`, `common/envelope.py`), đồng thời làm nguồn sinh tự động Spark `StructType` (`speed/lib/schemas.py`). |
| **jsonschema** | Draft 2020-12 (`Draft202012Validator`) | Validate message tại Producer của `gbfs_simulator` (`gbfs_simulator/simulator/schema.py`). |
| **Apache Kafka** | `4.3.1` (root & `kafka-docker`), `3.7.0` (`gbfs_simulator`) | Message broker chạy chế độ **KRaft** (không dùng ZooKeeper) làm xương sống truyền dữ liệu bất đồng bộ giữa Ingestion và Batch/Speed Layer. |
| **confluent-kafka** | `2.16.1` | Thư viện Kafka Producer/Consumer/AdminClient hiệu năng cao (nén `lz4`, `linger.ms=50`) dùng trong `ingestion`, `batch`, `gbfs_simulator`, `speed/scripts`. |
| **Apache Spark** | `3.5.3` (Speed), `3.5.1` (Batch Docker) | Speed Layer dùng **Spark Structured Streaming** (`spark-sql-kafka-0-10_2.12:3.5.3`) để đọc Kafka, xử lý watermark, deduplicate và gọi `foreachBatch`. Batch Docker cấu hình Spark `3.5.1` + `hadoop-aws:3.3.4`, tuy nhiên các job Batch hiện tại chủ yếu thực thi qua PyArrow/Pandas. |
| **PyArrow & Pandas** | `pyarrow>=16.0.0`, `pandas>=2.2.0` | Đọc/ghi trực tiếp Parquet (nén Snappy), tương tác LocalFS hoặc S3A (`pafs.S3FileSystem`), khử trùng lặp và thống kê Data Quality trong `batch/`. |
| **SeaweedFS** | `3.71` | Object Storage tương thích chuẩn S3 (`:8333`) thay thế MinIO để lưu trữ tầng Bronze/Silver/Gold/Checkpoints cho Batch Layer. |
| **Apache Airflow** | `2.9.2` (`SequentialExecutor`) | Điều phối luồng Batch hằng ngày qua DAG `gbfs_daily_batch_pipeline`. |
| **ClickHouse** | `24.8` (`clickhouse-connect==1.12.0`) | CSDL phân tích dạng cột (OLAP) thuộc Serving Layer, sử dụng `ReplacingMergeTree` và `MergeTree` với TTL tự động xóa dữ liệu cũ. |
| **Grafana** | `11.2.0` (`grafana-clickhouse-datasource`) | Trực quan hóa dữ liệu thời gian thực từ ClickHouse và vận hành Unified Alerting gửi thông báo về Telegram. |

---

## 6. Đối chiếu Chức năng Đã Triển Khai vs. Dự Kiến / Còn Thiếu (Implemented vs. Planned/Missing)

Đây là bảng phân biệt trung thực trạng thái thực tế của mã nguồn để phục vụ bảo vệ đồ án:

| Hạng mục | Trạng thái | Chi tiết thực tế trong mã nguồn |
| :--- | :--- | :--- |
| **Thu thập GBFS & Open-Meteo (`ingestion/polling.py`)** | **Đã triển khai đầy đủ** | Hỗ trợ đa luồng, `ttl`-based scheduling, dedup `last_updated`, `--raw` / `--raw-only`, `DlqEnvelope`, xuất JSONL hoặc Kafka. Hàm `from_raw_to_kafka()` trong `polling.py` hiện mới chỉ là `pass`. |
| **Bộ mô phỏng (`gbfs_simulator/`)** | **Đã triển khai đầy đủ** | Đủ động lực học Poisson, Token Bucket, 3 kịch bản `Storm`/`Truck`/`Outage`, Weather Markov, Free-floating fleet, JSON Schema validation, `DryRunSink`/`KafkaSink` + unit tests. |
| **Speed Layer (`speed/`)** | **Đã triển khai đầy đủ logic** | Chạy đủ 3 stream (`station_status`, `station_info`, `weather`), watermark + dedup, tính `ΔBikes`, lọc xe tải 3 tầng, 4 loại alert + cooldown, ghi ClickHouse/Console/JSONL + đo latency E2E. Tuy nhiên thư mục `speed/tests/` hiện **trống** (chỉ có `__init__.py`), dù `speed/README.md` có hướng dẫn chạy `pytest speed/tests/`. |
| **Batch Bronze $\rightarrow$ Silver $\rightarrow$ DQ (`batch/`)** | **Đã triển khai** | `kafka_to_bronze.py`, `bronze_to_silver.py`, `data_quality.py`, `daily_batch_dag.py` hoạt động và có unit test tại `batch/tests/test_batch_pipeline.py`. Lưu ý: các script Python hiện tại dùng **PyArrow + Pandas**, chưa dùng PySpark để phân tán dù `batch/storage.py` và `batch/docker-compose.yml` đã dựng sẵn cụm Spark 3.5.1. |
| **Batch Gold Aggregation & Đẩy sang ClickHouse** | **Chưa triển khai (Planned/Missing)** | Thư mục `data/gold/station_hourly`, `data/gold/station_profile_24h` được `ensure_local_layout()` tạo sẵn; DDL `serving/clickhouse/init/020_batch.sql` đã có bảng `station_flow_batch` và `batch_watermark`; `ClickHouseWriter` đã có `write_flow_batch()`, `get_watermark()`, `set_watermark()`. Tuy nhiên **chưa có script `silver_to_gold.py` hay job đẩy dữ liệu Batch sang ClickHouse**. |
| **Machine Learning Module** | **Chưa triển khai (Planned/Missing)** | DDL `serving/clickhouse/init/030_ml.sql` đã định nghĩa 3 bảng (`forecast_rt`, `station_cluster_batch`, `model_metrics`) và `ClickHouseWriter` có sẵn hàm ghi tương ứng, nhưng **không có mã nguồn ML** nào trong repository. |
| **Free Bike Status chuẩn hóa trong `common/`** | **Chưa triển khai (Planned/Missing)** | File `common/schemas/free_bike_status.py` đang rỗng (0 byte). Hiện `ingestion/polling.py` chỉ lưu `free_bike_status` ở dạng `RawEnvelope` (`RAW_ONLY_FEEDS`). Ngược lại, `gbfs_simulator` đã có chuẩn hóa `vehicle_status` qua `vehicle_status.v1.json` và `gbfs_client.py`. |
| **Đồng bộ tên Topic giữa các module** | **Có sự khác biệt (Đã xử lý cầu nối ở Speed)** | `common/envelope.py` định nghĩa `station.status`, `station.info`, `weather`; `gbfs_simulator/simulator_config.yaml` dùng `gbfs.station_status`, `gbfs.station_information`, `weather.open_meteo`; `gbfs_simulator/docker-compose.yml` tạo `station.status`, `station.info`, `weather`; `ingestion/create_topics.sh` tạo cả 2 bộ tên topic; và `speed/lib/spark_utils.py` dùng `subscribePattern` regex để đọc được cả hai. |
| **Thư mục rỗng ở root** | **Lưu ý cấu trúc** | Các thư mục `./clickhouse/init`, `./grafana/dashboards`, `./grafana/provisioning`, `./dags`, `./create-topics.sh` ở root đều trống. Cấu hình thực tế nằm trong `serving/clickhouse/init`, `serving/grafana`, `batch/dags`, `ingestion/create_topics.sh`. |
