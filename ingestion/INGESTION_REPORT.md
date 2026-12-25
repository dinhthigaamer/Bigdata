# Báo cáo Phần Ingestion Layer (ING-T1 → ING-T8)

## 1. Tổng quan kiến trúc
Ingestion Layer chịu trách nhiệm thu thập dữ liệu thời gian thực từ các nguồn GBFS (xe đạp công cộng) và Open-Meteo (thời tiết), chuẩn hóa về schema thống nhất, kiểm soát lỗi qua Dead Letter Queue (DLQ) và đẩy vào Kafka (KRaft mode).

- **Kafka Topics**: `station.status`, `vehicle.status`, `station.info`, `weather`, `ingestion.dlq` (và `raw.http_response` cho chế độ `--raw`).
- **Tài liệu schema**: `gbfs_simulator/docs/SCHEMAS.md` và `gbfs_simulator/schemas/*.v1.json`.

## 2. Live Poller & Mở rộng nguồn (ING-T2, ING-T6)
- **Code chính**: `ingestion/polling.py`, `ingestion/sinks.py`, `ingestion/const.py`.
- **Đa nguồn GBFS (ING-T6)**: Đã tích hợp 5 hệ thống trong `ingestion/const.py` (`bird-new-york`, `lyft_nyc`, `lime_new_york`, `veo-nyc`, `veo-nyq`) và hỗ trợ feed `free_bike_status` qua `FreeBikeStatusEnvelope` + `normalize_free_bike` cùng chuẩn schema với `station_status`, `station_information`.
- **Thời tiết Open-Meteo**: Poll định kỳ 15 phút (`WEATHER_INTERVAL = 900s`), gắn `observed_at` và `fetched_at`.

## 3. Giám sát nguồn & Bộ test Poller (ING-T5)
- **Module giám sát**: `ingestion/monitoring.py`.
  - **Xử lý HTTP 429**: `RateLimitError` đọc header `Retry-After` để chờ đúng thời gian server yêu cầu (hoặc exponential backoff nếu thiếu header), không xóa URL feed khi bị rate limit.
  - **Phát hiện đổi schema GBFS**: `detect_gbfs_schema_drift()` kiểm tra `version`, `missing_fields`, `extra_fields` trên từng snapshot.
  - **Độ phủ dữ liệu theo trạm**: `StationCoverageTracker` đối chiếu `station_information` và `station_status`, tính `%` độ phủ và xuất báo cáo JSON.
  - **Kafka Consumer Lag**: `get_kafka_consumer_lag()` đo lag theo từng topic/partition.
- **Bộ test**: `ingestion/tests/test_polling.py` (7/7 test cases pass với `PYTHONPATH=. ./venv/bin/pytest ingestion/tests/test_polling.py -v`).

## 4. Simulator & Kiểm thử tải (ING-T3, ING-T4, ING-T7)
- **Replay từ Parquet (ING-T3)**: `ingestion/replay.py` phát lại dữ liệu cũ với tốc độ cấu hình `1x` → `50x`.
- **Sinh giả lập (ING-T4)**: `gbfs_simulator/main.py` hỗ trợ Poisson 2 đỉnh sáng/chiều, Token Bucket rate limiting, cấu hình qua `gbfs_simulator/simulator_config.yaml` với 3 kịch bản: `storm` (mưa bão), `truck` (xe tải đổ xe), `outage` (mất kết nối).
- **Kết quả kiểm thử tải (ING-T7)** bằng `gbfs_simulator/load_test.py --sink dry-run --duration 1.0`:

| Mức tải mục tiêu (msg/s) | Thời gian (s) | Tổng message | Throughput đạt được (msg/s) | Avg serialize/produce (ms) | P95 (ms) | Lỗi |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 1.0 | 100 | 100.0 | 0.0815 | 0.1296 | 0 |
| 1,000 | 1.0 | 1,000 | 999.9 | 0.0268 | 0.0586 | 0 |
| 5,000 | 1.0 | 5,000 | 4,999.7 | 0.019 | 0.0334 | 0 |
| 10,000 | 1.0 | 10,000 | 9,999.4 | 0.0174 | 0.0283 | 0 |
| 25,000 | 1.0 | 25,000 | 24,999.4 | 0.0151 | 0.0244 | 0 |
| 50,000 | 1.0 | 49,998 | 49,997.4 | 0.0091 | 0.015 | 0 |

- **Khuyến nghị cấu hình Kafka Producer**: `batch.size=65536`, `linger.ms=10`, `compression.type=lz4`, `acks=1` khi chạy tải cao.

## 5. Kịch bản Demo Simulator (ING-T8)
1. **Khởi động Kafka & tạo topic**:
   ```bash
   cd gbfs_simulator && docker compose up -d
   bash ../ingestion/create_topics.sh
   ```
2. **Chạy Live Poller (thu thập dữ liệu thật)**:
   ```bash
   ./venv/bin/python -m ingestion.polling --sink kafka --kafka localhost:9092 --once
   ```
3. **Chạy Simulator với 3 kịch bản (`storm`, `truck`, `outage`)**:
   ```bash
   cd gbfs_simulator && ../venv/bin/python main.py --config simulator_config.yaml --scenario storm
   ```
4. **Chạy kiểm thử tải**:
   ```bash
   ./venv/bin/python gbfs_simulator/load_test.py --sink kafka --kafka localhost:9092 --rates 100,1000,10000,50000
   ```
