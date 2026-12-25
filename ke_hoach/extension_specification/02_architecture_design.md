# 02 — Thiết kế kiến trúc tích hợp

## 1. Kiến trúc tổng thể sau mở rộng

Thiết kế giữ nguyên 100% khung **Lambda + Medallion** hiện có (Kafka KRaft, Spark Structured Streaming Job A, Job C → Bronze/Silver/Gold Parquet, ClickHouse, Grafana), chỉ bổ sung **1 tiến trình nhẹ duy nhất** (`virtual-station-aggregator`) nằm giữa topic `vehicle.status` và `station.status` / `station.info`.

```mermaid
flowchart LR
    subgraph Sources["1. Nguồn dữ liệu (Ingestion)"]
        CB["Citi Bike (lyft_nyc)<br/>station_status + station_info"]
        VEO1["Veo Bronx (veo-nyc)<br/>free_bike_status + vehicle_types"]
        VEO2["Veo Queens (veo-nyq)<br/>free_bike_status + vehicle_types"]
        LIME["Lime NYC (lime_new_york, tùy chọn)<br/>free_bike_status + vehicle_types"]
        METEO["Open-Meteo (nyc)<br/>minutely_15"]
        POLL["ingestion/polling.py<br/>max(ttl, 60)s | bỏ rental_uris"]
        CB & VEO1 & VEO2 & LIME & METEO --> POLL
    end

    subgraph Kafka["2. Apache Kafka (KRaft 4.3.1)"]
        T_VS["vehicle.status (6p)<br/>key: system_id:vehicle_id"]
        T_SS["station.status (6p)<br/>key: system_id:station_id"]
        T_SI["station.info (3p, compact)<br/>key: system_id:station_id"]
        T_WT["weather (3p)"]
        T_DLQ["ingestion.dlq (1p)"]
    end

    POLL --> T_VS & T_SS & T_SI & T_WT & T_DLQ

    subgraph Agg["3. Virtual Station Aggregator (MỚI - Python)"]
        VSA["speed/jobs/virtual_station_aggregator.py<br/>• Loại xe depot 100m (40.9056, -73.8346)<br/>• Lọc xe khả dụng & pin yếu (< 5km)<br/>• Gom ô H3 res 8: system_id:h3_cell<br/>• num_docks_available = NULL<br/>• Phát ô 0 xe & anomaly guard<br/>• Lưu state JSON atomic"]
    end

    T_VS -->|Consumer group:<br/>gbfs-virtual-station-aggregator| VSA
    VSA -->|StationStatusEnvelope| T_SS
    VSA -->|StationInfoEnvelope<br/>(khi phát hiện ô mới)| T_SI

    subgraph Speed["4. Speed Layer (Job A - Spark Streaming)"]
        JOBA["speed/jobs/job_a_console.py<br/>• Giữ NULL num_docks_available<br/>• Không bật FULL cho trạm ảo<br/>• alerts_log ảo chỉ khi ô ≥ 10 xe<br/>• Ghi low_battery_count/ratio"]
    end

    T_SS & T_SI & T_WT --> JOBA

    subgraph Batch["5. Batch Layer (Job C + Airflow)"]
        JOBC["batch/kafka_to_bronze.py<br/>(+ vehicle.status)"]
        BRZ[("Bronze Parquet<br/>vehicle_status, station_status,<br/>station_information, weather")]
        SLV["batch/bronze_to_silver.py<br/>(+ vehicle_status, nullable docks)"]
        GLD["batch/silver_to_gold.py<br/>station_hourly (+ cột mở rộng)"]
        G2CH["batch/gold_to_clickhouse.py<br/>station_flow_batch + batch_watermark"]
        JOBC --> BRZ --> SLV --> GLD --> G2CH
    end

    T_VS & T_SS & T_SI & T_WT --> JOBC

    subgraph Serving["6. Serving Layer (ClickHouse + Grafana)"]
        CH[("ClickHouse 24.8 (bigdata.*)<br/>station_latest, station_status_rt,<br/>station_flow_rt, alerts_log,<br/>station_flow_batch, batch_watermark,<br/>dim_station, station_district")]
        FUS["v_station_flow_hourly<br/>(Query Fusion: Batch < T, RT >= T)"]
        GRAF["Grafana 11.2.0<br/>• Bản đồ chung<br/>• Bản đồ pin yếu<br/>• So sánh vùng (Bronx vs Queens)<br/>• So sánh hãng (Lime vs Veo)"]
        TG["Telegram Bot<br/>(chỉ lyft_nyc)"]
        JOBA --> CH
        G2CH --> CH
        CH --> FUS --> GRAF
        CH --> GRAF
        GRAF -->|Rule A/C lọc lyft_nyc| TG
    end
```

---

## 2. So sánh phương án kiến trúc cho bộ gom trạm ảo H3

| Tiêu chí | Phương án A (ĐÃ CHỌN): Service Python độc lập đọc `vehicle.status` → ghi `station.status` | Phương án B: Thêm stream Spark thứ 4 ngay trong Job A | Phương án C: Gom H3 trực tiếp bên trong `ingestion/polling.py` |
| :--- | :--- | :--- | :--- |
| Tái sử dụng pipeline hiện có | **Cao nhất**: `station.status` chứa cả trạm thật & ảo; Job A, Silver, Gold, Query Fusion dùng chung 1 đường. | Trung bình: phải tách nhánh ghi ở Spark và vẫn khó tái sử dụng cho Batch Bronze. | Thấp: phá vỡ trách nhiệm Ingestion layer; nếu quy tắc H3/depot đổi thì phải replay từ raw. |
| Tiêu thụ RAM/CPU | **Rất thấp** (~50–100 MB RAM, Python + `confluent-kafka` + `h3`). | Cao: thêm state Spark + shuffle + watermark cho hàng nghìn xe/phút. | Thấp, nhưng trộn logic nghiệp vụ vào poller HTTP. |
| Độc lập dữ liệu thô | **Đầy đủ**: `vehicle.status` được Job C lưu nguyên ở Bronze, có thể thay đổi res H3 và chạy lại. | Đầy đủ. | Mất dữ liệu đã chuẩn hóa nếu gom trước khi đẩy `vehicle.status`. |
| Phù hợp sơ đồ PDF mục 3 | **Khớp 100%**: `free_bike_status → vehicle.status → Gom ô H3 → station.status`. | Không khớp. | Không khớp. |

**Kết luận**: Chọn **Phương án A** (`speed/jobs/virtual_station_aggregator.py` + `speed/lib/virtual_station.py`).

---

## 3. Trách nhiệm từng thành phần mới / sửa đổi

| Thành phần | Mới / Sửa | Lý do cần thiết | Phụ thuộc vào | Thành phần phụ thuộc vào nó |
| :--- | :--- | :--- | :--- | :--- |
| `common/virtual_station.py` | Mới | Tập trung hằng số (H3 res 8, depot `(40.9056, -73.8346)`, bán kính 100 m, pin yếu 5.000 m, mapping `operator`, quy tắc vùng Veo/Lime). | `h3` (optional fallback chỉ cho test nếu không gọi H3) | `ingestion/`, `speed/`, `serving/`, `batch/` |
| `common/schemas/free_bike_status.py` + `common/envelope.py` | Sửa | Sửa bug `FreeBikeStatusEnvelope.key()` và `AnyEnvelope`; thêm `operator`, `vehicle_id`, `vehicle_type`, `feed_last_updated`; bỏ `rental_uris`. | `pydantic` | `ingestion/`, `batch/`, `speed/` |
| `common/schemas/station_status.py` + `common/schemas/station_info.py` | Sửa | Cho phép `num_docks_available: Optional[int]`, thêm `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` (mặc định tương thích ngược). | `pydantic` | `speed/`, `batch/`, `serving/` |
| `ingestion/const.py` + `ingestion/polling.py` | Sửa | Bỏ `bird-new-york`, thêm cờ bật/tắt Lime, enforce `max(ttl, 60)`s, tải `vehicle_types` để map loại xe, sửa `COVERAGE_TRACKER` với `free_bike_status`. | `common/` | Kafka topics |
| `ingestion/monitoring.py` | Sửa | Theo dõi số bản ghi, độ trễ `ingest_ts - feed_last_updated` và trạng thái theo từng `system_id` (gồm cả `free_bike_status`). | Không | Báo cáo vận hành & debug |
| `speed/lib/virtual_station.py` + `speed/jobs/virtual_station_aggregator.py` | Mới | Đọc `vehicle.status`, gom snapshot theo `(system_id, feed_last_updated)`, lọc kho + khả dụng, gom H3 res 8, phát ô 0 xe, chống false-zero, xuất `StationStatusEnvelope` & `StationInfoEnvelope`. | Kafka, `common/`, `h3` | Topic `station.status`, `station.info`, Job A, Batch |
| `speed/lib/*` (Job A) | Sửa | Không ép `num_docks_available=None` về `0`; tắt cảnh báo `FULL` khi `docks is None`; giới hạn `alerts_log` ảo cho ô baseline ≥ 10 xe; truyền `operator`, `h3_cell`, `is_virtual`, `low_battery_count`, `low_battery_ratio` xuống ClickHouse. | `common/`, ClickHouse | ClickHouse Real-time View |
| `batch/config.py`, `kafka_to_bronze.py` | Sửa | Nhận `vehicle.status` ghi vào Bronze Parquet (`bronze/vehicle_status/...`). | `common/`, PyArrow/S3A | `bronze_to_silver.py`, tiêu chí hoàn thành |
| `batch/bronze_to_silver.py`, `silver_to_gold.py`, `gold_to_clickhouse.py`, `dags/daily_batch_dag.py` | Sửa | Hỗ trợ `vehicle_status` ở Silver, `num_docks_available=None` ở Silver/Gold, thêm cột mở rộng ở `station_hourly` và `station_flow_batch`, cho phép bỏ qua `forecast_features` / `station_profile_24h` trong đợt mở rộng. | `common/`, `ch_writer`, SeaweedFS/Local | ClickHouse Batch View & Query Fusion |
| `serving/clickhouse/init/*.sql` | Sửa | Cho `num_docks_available` thành `Nullable(UInt16)`, thêm cột mở rộng vào các bảng RT/Batch/Dim, cập nhật `v_dim_station` và `v_station_flow_hourly`. | ClickHouse 24.8 | Job A, Batch, Grafana |
| `serving/boostrap/district.py`, `load_dim_station.py` | Sửa | Áp dụng quy tắc vùng cho `veo-nyc`/`veo-nyq` (theo `system_id`) và trạm ảo Lime (`lat >= 40.79`). | `common/virtual_station.py` | `bigdata.station_district`, `v_dim_station` |
| `serving/grafana/provisioning/alerting/rules.yaml` | Sửa | Lọc `system_id = 'lyft_nyc'` trên Rule A và Rule C để Telegram chỉ gửi cho Citi Bike. | ClickHouse | Telegram Bot |
| `serving/grafana/dashboards/*.json` | Mới / Sửa | Bản đồ micromobility chung, bản đồ pin yếu, panel so sánh Veo Bronx vs Queens, panel so sánh Lime vs Veo. | `v_dim_station`, `station_latest`, `v_station_flow_hourly` | Người dùng / Demo |

---

## 4. Luồng xử lý dữ liệu chi tiết

### 4.1 Luồng xe tự do theo từng chu kỳ snapshot

1. `ingestion/polling.py` gọi `gbfs.json` của `veo-nyc`, `veo-nyq` (và `lime_new_york` nếu bật).
2. Poller gọi `vehicle_types` (nếu có trong `gbfs.json`, dùng `FETCH_ONCE_FEEDS`) để xây bảng tra `system_id -> {vehicle_type_id -> form_factor}`.
3. Poller gọi `free_bike_status` mỗi `max(ttl, 60)` giây. Nếu `last_updated` mới:
   - Chuẩn hóa từng xe thành `FreeBikeStatus` (bỏ `rental_uris`, gán `feed_last_updated = last_updated`, gán `operator`, `vehicle_type`, giữ `current_range_meters`).
   - Đóng gói `FreeBikeStatusEnvelope` (key = `<system_id>:<vehicle_id>`) gửi lên `vehicle.status`.
4. Hai consumer độc lập cùng đọc `vehicle.status`:
   - **Job C** (`gbfs-batch-bronze-writer`): ghi nguyên bản `raw_envelope` vào `bronze/vehicle_status/year=/month=/day=/hour=/`.
   - **Virtual Station Aggregator** (`gbfs-virtual-station-aggregator`):
     - Gom toàn bộ bản ghi cùng `(system_id, feed_last_updated)` vào buffer trong cửa sổ flush (mặc định chờ `5 giây` im lặng hoặc `20 giây` tối đa kể từ bản ghi đầu của snapshot đó).
     - Khi snapshot đủ/hết hạn chờ, chạy **Anomaly Guard**: kiểm tra số xe hợp lệ có bị sụt giảm bất thường so với rolling median / EMA của hệ thống đó hay không (ngưỡng đề xuất: `< 50%` mức tham chiếu khi đã có ≥ 3 snapshot lịch sử, hoặc `== 0`). Nếu bất thường → **bỏ cả chu kỳ**, log WARNING, không phát `0`.
     - Loại xe trong bán kính `100 m` quanh `(40.9056, -73.8346)`.
     - Lọc xe khả dụng: `not is_disabled and not is_reserved and (current_range_meters is None or current_range_meters > 0)`.
     - Tính `h3_cell = h3.latlng_to_cell(lat, lon, 8)` cho từng xe khả dụng.
     - Nhóm theo `h3_cell`: đếm `num_bikes_available`, `low_battery_count` (`0 < current_range_meters < 5000`), `low_battery_ratio`, `num_ebikes_available` (xe `vehicle_type in ("ebike", "electric_bike", "bicycle")`), `vehicle_types_available` (count theo `vehicle_type`).
     - Với mọi `h3_cell` thuộc `prev_active_cells[system_id]` mà không xuất hiện trong snapshot hiện tại: phát bản ghi **0 xe** (`num_bikes_available = 0`, `low_battery_count = 0`, `low_battery_ratio = 0.0`).
     - Mọi bản ghi trạm ảo đặt: `station_id = f"{system_id}:{h3_cell}"`, `num_docks_available = None`, `last_reported = feed_last_updated`, `is_virtual = True`, `operator`, `h3_cell`.
     - Với ô `h3_cell` mới chưa gửi `station.info`: phát `StationInfoEnvelope` với `name = f"[{district}] {operator.title()} {h3_cell}"`, `(lat, lon) = h3.cell_to_latlng(h3_cell)`, `capacity = None`, `is_virtual = True`, `operator`, `h3_cell`.
     - Publish vào `station.status` (key = `<system_id>:<h3_cell>`), commit offset Kafka, và lưu state atomic.

### 4.2 Giao tiếp giữa các service

| Từ | Tới | Giao thức / Định dạng | Key / Partition |
| :--- | :--- | :--- | :--- |
| `ingestion/polling.py` | Kafka (`vehicle.status`, `station.status`, `station.info`, `weather`, `ingestion.dlq`) | JSON Envelope v1.0 (lz4) | GBFS trạm: `system_id:station_id`; xe tự do: `system_id:vehicle_id` |
| `virtual-station-aggregator` | Kafka (`station.status`, `station.info`) | JSON `StationStatusEnvelope` / `StationInfoEnvelope` v1.0 (lz4) | `system_id:h3_cell` |
| `spark-speed` (Job A) | ClickHouse (`bigdata.*`) | HTTP `:8123` (`clickhouse-connect`) | Insert batch mỗi micro-batch 5s |
| `batch/kafka_to_bronze.py` (Job C) | SeaweedFS S3A `:8333` hoặc `./data/bronze` | Parquet Snappy | Hive partition `year=/month=/day=/hour=` |
| `batch/gold_to_clickhouse.py` | ClickHouse (`station_flow_batch`, `batch_watermark`) | HTTP `:8123` (`ch_writer`) | Insert theo chunk 5.000 dòng |
| `grafana` | ClickHouse | HTTP `:8123` (`grafana-clickhouse-datasource`) | Read-only SQL |
| `grafana` | Telegram Bot API | HTTPS webhook | Alerting Rule A/C lọc `system_id = 'lyft_nyc'` |

---

## 5. Xử lý lỗi và phục hồi (Failure Handling)

1. **HTTP 429 / Timeout từ API Veo hoặc Lime**: `ingestion/polling.py` đã có `RateLimitError` + exponential backoff (tối đa `MAX_BACKOFF = 300s`). Với lỗi liên tiếp ≥ 3 lần thì xóa URL để `discover()` lại `gbfs.json`.
2. **Feed `free_bike_status` trả rỗng hoặc sụt bất thường**: `virtual-station-aggregator` kích hoạt Anomaly Guard (bỏ qua chu kỳ, giữ nguyên `prev_active_cells` cũ, ghi log cảnh báo), tránh làm bẩn `station_latest` và `alerts_log` bằng hàng nghìn ô `0 xe`.
3. **Crash / Restart `virtual-station-aggregator`**: Lưu `prev_active_cells`, `emitted_info_cells`, `history_counts`, và `last_feed_ts` ra file JSON atomic (`.tmp` → `os.replace`, có `.bak` fallback) **sau khi** flush Kafka thành công; Kafka consumer `enable.auto.commit=False`, chỉ commit sau khi flush Producer thành công.
4. **H3 Aggregator thiếu `vehicle_types`**: Nếu hệ thống không có feed `vehicle_types` hoặc gọi lỗi, fallback `vehicle_type = item.get("vehicle_type") or "unknown"` — tuyệt đối không chặn luồng gom H3.
5. **ClickHouse nâng cấp schema trên volume cũ**: Vì `docker-entrypoint-initdb.d` chỉ chạy lần đầu khi volume rỗng, đặc tả cung cấp câu lệnh `ALTER TABLE` migration idempotent trong `serving/clickhouse/migrations/` (chạy thủ công hoặc qua `serving-init`) song song với việc cập nhật `serving/clickhouse/init/*.sql` cho lần dựng mới.
6. **Airflow/Batch lỗi giữa ngày**: `write_parquet_partition_atomic()` đảm bảo chạy lại cùng `--date` là idempotent; `batch_watermark` chỉ cập nhật sau khi `station_flow_batch` ghi thành công.

---

## 6. Kiến trúc triển khai Docker (Mục tiêu cho giai đoạn triển khai)

*Lưu ý: Tài liệu này chỉ **đặc tả** thay đổi; **không** sửa `docker-compose.yml` trong phiên lập kế hoạch.*

Khi triển khai:
- Giữ nguyên toàn bộ service hiện có trong `docker-compose.yml`: `kafka`, `kafka-init`, `clickhouse`, `serving-init`, `serving-metrics`, `spark-speed`, `grafana`, `seaweedfs`, `spark-master`, `spark-worker`, `airflow`, `ml-inference`.
- **Thêm 1 service mới** `virtual-station-aggregator` dùng chung image build từ `speed/Dockerfile` (đã có Python 3.11 + `confluent-kafka` + `pydantic` + chỉ cần thêm `h3`), command:
  `python -m speed.jobs.virtual_station_aggregator --kafka kafka:29092 --state /checkpoints/virtual_station_state.json`
- Gắn volume `spark_checkpoints:/checkpoints` để state bền vững qua restart.
- Thêm biến môi trường điều khiển nguồn (ví dụ `ENABLE_LIME=false`, `ENABLED_SYSTEMS=lyft_nyc,veo-nyc,veo-nyq`) cho `ingestion/polling.py` (poller hiện chạy trên host hoặc container riêng tùy nhóm).
- Đồng bộ bổ sung `seaweedfs-init` từ `batch/docker-compose.yml` vào root `docker-compose.yml` để bucket `bronze/silver/gold/checkpoints` luôn tồn tại khi chạy S3A.
- **Giữ nguyên** `ml-inference` hoặc chạy có chọn lọc (`docker compose up -d ...` không bắt buộc khởi động `ml-inference` khi demo đợt mở rộng).
