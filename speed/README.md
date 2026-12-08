# Layer 3 — Speed Layer (Spark Structured Streaming)

Thư mục này chứa toàn bộ code xử lý luồng thời gian thực (Job A) cho kiến trúc Lambda:

* **`speed/config.yaml` & `speed/lib/config.py`**: File cấu hình dùng chung (`streaming` với `watermark_mode: snapshot_ts`, `delta`, `alerts`, `storage` — mặc định `--sink both`, ClickHouse `bigdata` & JSONL path).
* **`serving/clickhouse/init/010_realtime.sql`**: DDL ClickHouse chuẩn dùng chung trên `bigdata` (`dim_station`, `station_status_rt`, `station_latest`, `station_flow_rt`, `alerts_log`, `weather_latest`).
* **`speed/lib/schemas.py`**: Tự động sinh Spark `StructType` trực tiếp từ các model Pydantic trong `common/`.
* **`speed/lib/transforms.py`**: Parse JSON Envelope từ Kafka cho cả 3 nhóm topic (`gbfs.station_status`/`station.status`, `gbfs.station_information`/`station.info`, `weather.open_meteo`/`weather` `observed`), chuẩn hóa timestamp UTC & `ingest_ts`, đặt **Watermark**, loại bỏ **dữ liệu đến trễ** và **khử trùng lặp**.
* **`speed/lib/processor.py`**: Bộ xử lý stateful `StatefulStationProcessor` xuất `StationStatusRtRecord` (mỗi chu kỳ cho ML Module), `WeatherRecord`, `DeltaRecord` (lọc nhiễu 3 tầng -> `station_flow_rt`), `AlertRecord` (4 cờ + cooldown 15 phút -> `alerts_log` & `speed/logs/alerts_log.jsonl`), và `StationInfoRecord` (`dim_station`).
* **`speed/lib/sinks.py`**: Tầng ghi đầu ra (`ConsoleSink`, `JsonlSink`, `ClickHouseSink`, `CompositeSink`) tự động gắn `written_ts` (UTC), thống kê độ trễ `min/p50/p95/max` mỗi micro-batch và ghi đồng bộ vào 6 bảng `bigdata.*`.
* **`speed/lib/spark_utils.py`**: Tạo `SparkSession` UTC, `read_kafka_topic` (hỗ trợ `subscribePattern` cho cả tên topic `main` và PR #12), `configure_trigger` và `ConsoleBatchMetricsListener`.
* **`speed/jobs/`**: Đã tách gọn thành `cli.py`, `status_stream.py`, `weather_stream.py`, `info_stream.py` và orchestrator `job_a_console.py` (hỗ trợ `--sink console|jsonl|clickhouse|both|all`).
* **`speed/scripts/replay_to_kafka.py`**: Bơm dữ liệu mẫu vào Kafka (`test-scenarios`, `delta-alert-scenarios`, `mock-files`, hỗ trợ `--live-ingest-ts` để đo độ trễ thực).
* **`speed/docker-compose.yml` & `speed/Dockerfile`**: Môi trường Docker chạy riêng cho Layer 3 (`python:3.11.10-slim-bookworm` + OpenJDK 11 + Apache Spark `3.5.3` + Kafka SQL connector), cài dependency từ [../requirements.txt](../requirements.txt).

---

## 1. Chạy cùng hệ thống gốc (`docker-compose.yml` + Ingestion live)

```bash
# 1. Khởi tạo 5 service cần thiết (không bật batch/grafana nặng)
docker compose up -d --build kafka kafka-init clickhouse serving-init spark-speed

# 2. Bơm dữ liệu thực từ GBFS + Open-Meteo vào Kafka
python -m ingestion.polling --sink kafka --kafka localhost:9092

# 3. Xem bảng Status, Delta, Alerts và latency từng micro-batch
docker logs -f --tail 50 spark-speed
```

Hoặc chạy riêng Layer 3 bằng `speed/docker-compose.yml` (mặc định nối vào network `kafka-docker_default`, đọc `kafka:29092`):

```bash
# 1. Đảm bảo Kafka đang chạy (nếu dùng kafka-docker/)
docker compose -f kafka-docker/docker-compose.yml up -d

# 2. Build & chạy Layer 3
docker compose -f speed/docker-compose.yml up -d --build

# 3. Xem bảng Status, Delta, Alerts và metrics từng micro-batch
docker logs -f --tail 50 spark-speed
```

Nếu bật Kafka từ file `docker-compose.yml` ở root (mạng `bikeshare_net`), truyền thêm biến `DOCKER_NETWORK=bikeshare_net`:

```bash
DOCKER_NETWORK=bikeshare_net docker compose -f speed/docker-compose.yml up -d --build
```

> **Lưu ý về `localhost:9092`:** Container trong Docker **không** dùng `host.docker.internal:9092` để nối tới `kafka_l1`, vì broker quảng bá `EXTERNAL://localhost:9092` khiến client trong container tự gọi vào chính mình. Luôn nối qua cùng Docker network (`kafka-docker_default` hoặc `bikeshare_net`) với địa chỉ `kafka:29092`.

---

## 2. Chạy test kịch bản & Kiểm thử tự động

```bash
# Chạy toàn bộ unit + PySpark tests trong container spark-speed
docker compose exec spark-speed pytest speed/tests/ -v

# Bơm kịch bản test ΔBikes + lọc xe tải + EMPTY 3 chu kỳ + cooldown 15 phút vào Kafka (gắn ingest_ts live)
python -m speed.scripts.replay_to_kafka --mode delta-alert-scenarios --live-ingest-ts

# Chạy Job A 1 lần với sink ClickHouse + Console (--sink both --once)
docker compose -f speed/docker-compose.yml --profile clickhouse up -d
docker compose -f speed/docker-compose.yml run --rm spark-speed \
  python -m speed.jobs.job_a_console --kafka kafka:29092 --checkpoint /checkpoints/job_a_delta_test --sink both --once

# Hoặc kiểm thử nhanh ghi JSONL cục bộ (--sink jsonl) không cần ClickHouse
docker compose -f speed/docker-compose.yml run --rm spark-speed \
  python -m speed.jobs.job_a_console --kafka kafka:29092 --checkpoint /checkpoints/job_a_jsonl_test --sink jsonl --once
```

---

## 3. Reset Checkpoint khi chuyển giữa dữ liệu test và dữ liệu live

Nếu bạn từng bơm dữ liệu test có timestamp mới hơn (hoặc chạy lại từ đầu sau khi xóa topic Kafka), hãy xóa volume checkpoint cũ (bao gồm cả `station_state.json`) trước khi bật lại `spark-speed`:

```bash
docker compose -f speed/docker-compose.yml down -v
docker compose -f speed/docker-compose.yml up -d
```

---

## 4. Lưu ý về Watermark & `last_reported`

* **Fallback khi `last_reported` bị `null`:** Dữ liệu thực tế trong `out/` và feed live có một số trạm `last_reported: null`. Job A tạo cột `event_ts = coalesce(last_reported, snapshot_ts)` để đảm bảo các bản ghi này vẫn tham gia watermark và khử trùng lặp đúng.
* **Chế độ Watermark:** Mặc định `watermark_mode: snapshot_ts` (cấu hình trong `speed/config.yaml`) để giữ được cả các trạm ít biến động khi poll live GBFS có `last_reported` cũ hơn ngưỡng watermark. Có thể chuyển sang `--watermark-mode last_reported` nếu muốn lọc trễ và dedup trực tiếp theo `last_reported`.
