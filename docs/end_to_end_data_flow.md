# Luồng Dữ Liệu Đầu Cuối & Phân Tích Chuyên Sâu (End-to-End Data Flow & Technical Deep Dive)

Tài liệu này truy vết vòng đời hoàn chỉnh của một bản ghi GBFS từ lúc phát sinh tại nguồn cho tới khi xuất hiện trên dashboard Grafana, đồng thời hệ thống hóa các khái niệm Big Data cốt lõi được cài đặt trong mã nguồn để phục vụ bảo vệ đồ án.

---

## 1. Truy vết Vòng đời Bản ghi GBFS (`station_status`) từ đầu đến cuối

Giả sử hệ thống Citi Bike NYC (`lyft_nyc` hoặc `citi-bike-nyc`) vừa cập nhật trạng thái của trạm `station_id = "66dddc08-..."`. Bản ghi sẽ đi qua các bước sau:

### Bước 1: Thu thập & Chuẩn hóa tại Ingestion (`ingestion/polling.py`, `common/`)
1. `FeedTask` của `lyft_nyc/station_status` đến hạn (`next_due <= time.monotonic()`) được `ThreadPoolExecutor` giao cho `worker_run()`.
2. `fetch_json(session, task.url)` gửi HTTP GET lấy JSON từ endpoint `station_status.json`, tính `body_sha256` và `body_bytes`.
3. Kiểm tra `last_updated` khác `task.last_updated` (nếu trùng thì bỏ qua, đợi `UNCHANGED_RETRY = 5s`).
4. *(Nếu bật `--raw`)*: `capture_raw()` bọc nguyên HTTP response vào `RawEnvelope` và gửi lên topic `raw.http_response`.
5. `normalize_status(feed, system_id)` (`common/schemas/station_status.py`) chuyển `last_reported` (epoch giây v2 hoặc ISO v3) và `feed["last_updated"]` (`snapshot_ts`) sang `datetime` UTC, tạo đối tượng Pydantic `StationStatus` kèm `ingest_ts = now(UTC)`.
6. `StationStatusEnvelope.build(feed, m)` (`common/envelope.py`) bọc `StationStatus` vào envelope có `schema_version = "1.0"`, `record_type = "station_status"`, `fetched_at = now(UTC)`. Nếu có lỗi schema, `DlqEnvelope` được gửi vào `ingestion.dlq`.

### Bước 2: Truyền tải qua Apache Kafka (`KafkaSink` $\rightarrow$ Broker)
1. `KafkaSink.send()` (`ingestion/polling.py`) gọi `producer.produce("station.status", key=r.key(), value=r.model_dump_json())` với cấu hình `linger.ms=50`, `compression.type=lz4`.
2. Key là `"lyft_nyc:66dddc08-..."`, giúp Kafka định tuyến mọi bản tin của trạm này vào **cùng 1 trong 6 partition** của topic `station.status`, bảo toàn thứ tự theo thời gian.

### Bước 3A: Nhánh Speed Layer (`speed/`) — Xử lý thời gian thực
1. `read_kafka_topic()` (`speed/lib/spark_utils.py`) đọc liên tục từ `subscribePattern = "^(gbfs\\.station_status|station\\.status)$"`.
2. `parse_station_status_envelope()` (`speed/lib/transforms.py`) dùng `from_json()` với `STATION_STATUS_ENVELOPE_SCHEMA` (sinh tự động từ Pydantic trong `speed/lib/schemas.py`), lọc `schema_version` major `"1"` và `record_type IN ("station_status", "station.status")`, ép cột thời gian thành UTC Timestamp.
3. `dedup_and_watermark_station_status()` tạo `event_ts = coalesce(last_reported, snapshot_ts)`, đặt `.withWatermark("snapshot_ts", "10 minutes")` (hoặc `"event_ts"` theo `--watermark-mode`), rồi `.dropDuplicates(["system_id", "station_id", "snapshot_ts"])`.
4. Cứ mỗi `5 seconds` (`trigger(processingTime="5 seconds")`), `foreachBatch(process_micro_batch)` (`speed/jobs/status_stream.py`) thu kết quả về Driver qua `batch_df.collect()` và gọi `StatefulStationProcessor.process_status_batch(rows, batch_id)`:
   - Kiểm tra `batch_id != self.last_batch_id`, sắp xếp theo `(system_id, station_id, event_ts, snapshot_ts)`.
   - Sinh `StationStatusRtRecord` (gắn `capacity` & `station_name` từ cache `station_info`).
   - `_compute_delta_record()` tính `raw_delta = bikes - prev_bikes`, áp dụng lọc nhiễu 3 tầng (trạm offline/gap > 30p, xe tải điều phối `|Δ| > 15` hoặc swing `>= 50%`, và nhu cầu thuê/trả thực) tạo `DeltaRecord`.
   - `_evaluate_station_alerts()` kiểm tra 4 cờ (`EMPTY`, `FULL`, `DISCONNECTED`, `LOW_BATTERY`) kèm debounce 3 chu kỳ và cooldown 15 phút, kết hợp vòng quét batch-level phát hiện trạm ngừng gửi tin > 300s, tạo `AlertRecord` và append vào `speed/logs/alerts_log.jsonl`.
   - Lưu trạng thái `StationState` nguyên tử ra `<checkpoint>/station_state.json`.
5. `CompositeSink` gắn `written_ts` (`stamp_written_ts()`), log `LatencyStats` (`min/p50/p95/max`), in console và gọi `ClickHouseSink` (bảo vệ bằng `threading.Lock()`, retry 5 lần) để `INSERT` vào:
   - `bigdata.station_status_rt` (lịch sử 30 ngày)
   - `bigdata.station_latest` (trạng thái mới nhất mỗi trạm)
   - `bigdata.station_flow_rt` (chỉ khi `is_rebalance == 0` và có `rent_delta > 0` hoặc `return_delta > 0`)
   - `bigdata.alerts_log` (khi có alert active/resolved)

### Bước 3B: Nhánh Batch Layer (`batch/`) — Lưu trữ lịch sử & Kiểm định
1. `batch/kafka_to_bronze.py` (consumer group `gbfs-batch-bronze-writer`, `enable.auto.commit=False`) đọc từ topic `station.status`, gom 2.000 bản ghi hoặc mỗi 60s ghi nguyên cột `raw_envelope` vào Bronze Parquet `year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet`, sau đó mới commit offset đồng bộ.
2. Hằng ngày lúc `00:15 UTC`, Airflow DAG `gbfs_daily_batch_pipeline` (`batch/dags/daily_batch_dag.py`) chạy `PythonSensor` kiểm tra Bronze partition, sau đó gọi `batch/bronze_to_silver.py`:
   - Parse lại qua `common.envelope.parse_envelope()`.
   - Tách bản ghi lỗi hoặc `last_reported is None` sang `silver/quarantine/station_status/date=YYYY-MM-DD/quarantine.parquet`.
   - Khử trùng lặp theo `("system_id", "station_id", "last_reported")` giữ bản có `("ingest_ts", "fetched_at")` mới nhất, ghi ra `silver/station_status/date=YYYY-MM-DD/data.parquet`.
3. Tiếp theo, Airflow gọi `batch/data_quality.py` kiểm tra độ đầy đủ & hợp lệ, xuất `gold/dq_reports/date=YYYY-MM-DD/{report.json, summary.parquet}`. *(Phần tổng hợp từ Silver sang `bigdata.station_flow_batch` trong ClickHouse hiện chưa được triển khai).*

### Bước 4: Truy vấn & Giám sát trên Grafana (`serving/grafana/`)
1. Grafana thực hiện truy vấn SQL qua `grafana-clickhouse-datasource` (HTTP `:8123`), sử dụng `FINAL` hoặc `argMax(..., version_col)` để đọc dữ liệu sạch từ các bảng `ReplacingMergeTree` và hiển thị trên 3 dashboard (`my-dashboard.json`, `system_status.json`, `trang_thai.json`).
2. Định kỳ mỗi 1 phút / 5 phút, Grafana Unified Alerting đánh giá 3 rules (`Rule A`, `Rule B`, `Rule C`) và gửi cảnh báo qua Telegram Bot API.

---

## 2. Biểu đồ Sequence End-to-End & Biến đổi Cấu trúc Dữ liệu (Mermaid)

### 2.1. End-to-End Sequence Diagram
```mermaid
sequenceDiagram
    autonumber
    participant API as GBFS API / Simulator
    participant ING as Ingestion (polling.py)
    participant KFK as Kafka (station.status)
    participant SPK as Spark Speed (status_stream)
    participant PRC as StatefulStationProcessor
    participant CH as ClickHouse (bigdata)
    participant BAT as Batch (Bronze->Silver->DQ)
    participant GRF as Grafana + Telegram

    API-->>ING: HTTP GET station_status.json
    ING->>ING: normalize_status() + StationStatusEnvelope
    ING->>KFK: produce(key="system:station", lz4)

    par Speed Path (Real-time ~5s)
        KFK->>SPK: readStream (subscribePattern)
        SPK->>SPK: from_json() + withWatermark(10m) + dropDuplicates()
        SPK->>PRC: foreachBatch -> process_status_batch(rows, batch_id)
        PRC->>PRC: Sort, ΔBikes 3-tier filter, 4 Alerts + Cooldown
        PRC->>PRC: Atomic save station_state.json
        PRC-->>SPK: StatusBatchResult(status_rt, deltas, alerts)
        SPK->>CH: ClickHouseSink.insert (status_rt, latest, flow_rt, alerts_log)
    and Batch Path (Near-real-time Bronze + Daily Silver/DQ)
        KFK->>BAT: kafka_to_bronze.py (poll & buffer 2000/60s)
        BAT->>BAT: Flush Bronze Parquet + sync commit offset
        Note over BAT: Airflow 00:15 UTC: bronze_to_silver -> Silver + Quarantine -> data_quality -> Gold DQ
    end

    GRF->>CH: SQL Queries (FINAL / argMax) & Alert Rules (1m/5m)
    GRF-->>GRF: Render Geomap, Flow BarChart, Heatmap, Alerts Table
    GRF->>GRF: Rule A/B/C triggered -> Send Telegram HTML
```

### 2.2. Biến đổi Cấu trúc Dữ liệu (Schema Evolution) qua các Tầng
```mermaid
flowchart LR
    S1["1. Raw GBFS JSON<br/>data.stations[]<br/>(v2.2 / v2.3 / v3.0)"] -->|normalize_status| S2["2. Pydantic StationStatus<br/>+ StationStatusEnvelope<br/>(UTC ISO-8601, version 1.0)"]
    S2 -->|Spark from_json + Transforms| S3["3. Spark Flat DataFrame<br/>+ event_ts = coalesce(last_reported, snapshot_ts)<br/>+ kafka_partition, kafka_offset"]
    S3 -->|StatefulStationProcessor| S4["4A. StationStatusRtRecord<br/>4B. DeltaRecord (rent/return/rebalance)<br/>4C. AlertRecord (4 flags + details)"]
    S4 -->|ClickHouseSink| S5["5. ClickHouse Tables<br/>station_status_rt, station_latest,<br/>station_flow_rt, alerts_log"]
    S2 -->|kafka_to_bronze| B1["Bronze Parquet<br/>(raw_envelope string,<br/>year/month/day/hour)"]
    B1 -->|bronze_to_silver| B2["Silver Parquet (date=)<br/>+ Quarantine Parquet"]
    B2 -->|data_quality| B3["Gold DQ Reports<br/>(report.json + summary.parquet)"]
```

---

## 3. Phân Tích Chuyên Sâu Các Khái Niệm Big Data (Technical Deep Dive)

Bảng dưới đây đối chiếu trực tiếp giữa **lý thuyết Big Data** và **cách cài đặt thực tế trong mã nguồn** (Phase 4):

| Khái niệm Big Data | Lý thuyết cốt lõi | Cài đặt thực tế trong Repository |
| :--- | :--- | :--- |
| **Data Ingestion Patterns** | Tách biệt mô hình Pull (Polling theo lịch) và Push/Simulation, lưu trữ raw (Raw Data Capture) và Dead Letter Queue (DLQ) cho bản ghi lỗi. | `ingestion/polling.py` dùng Pull đa luồng (`ThreadPoolExecutor(8)`), tự điều chỉnh tần suất theo `ttl` của feed, exponential backoff khi lỗi mạng, hỗ trợ `--raw` ghi `RawEnvelope` vào `raw.http_response` và `DlqEnvelope` vào `ingestion.dlq`. `gbfs_simulator` dùng Push theo tick với `TokenBucket` & `SchemaRegistry`. |
| **Kafka Producer / Consumer Architecture** | Producer nén batch, giữ thứ tự theo key hash vào partition; Consumer quản lý offset thủ công để đạt At-Least-Once. | Producer dùng `linger.ms=50`, `compression.type=lz4`, simulator bật `enable.idempotence=True`. Key `system_id:station_id` giữ thứ tự theo trạm. Batch consumer (`kafka_to_bronze.py`) dùng `enable.auto.commit=False` và chỉ commit sau khi flush Parquet; Speed consumer dùng Spark Checkpoint lưu offset range. |
| **Batch vs Stream Processing** | Stream ưu tiên độ trễ thấp (giây) trên trạng thái gần nhất; Batch ưu tiên độ chính xác toàn cục, xử lý lại lịch sử và kiểm định chất lượng dữ liệu cả ngày. | Speed Layer (`speed/`) chạy trigger `5 seconds`, tính `ΔBikes` & alert tức thì cho điều hành. Batch Layer (`batch/`) lưu lại toàn bộ `raw_envelope`, chạy lại theo ngày qua Airflow để loại bỏ mọi bản ghi trùng xuyên batch, cách ly dữ liệu lỗi sang Quarantine và tính độ phủ 24h (`data_quality.py`). |
| **Spark Transformations & Actions** | Transformations (lazy: `select`, `filter`, `from_json`, `withWatermark`, `dropDuplicates`) chỉ dựng kế hoạch thực thi (DAG); Actions (`collect`, `show`, `writeStream.start`) mới kích hoạt thực thi. | Trong `speed/lib/transforms.py` và `speed/jobs/status_stream.py`, toàn bộ bước parse JSON, filter version, coalesce, watermark và dedup là lazy transformations; ở mỗi micro-batch, `foreachBatch` gọi `batch_df.persist()`, `batch_df.show()`, và `batch_df.collect()` là actions đẩy dữ liệu về Driver. |
| **Watermarking & Windowing** | Watermark $W = \max(\text{event\_time}) - \text{delay}$ cho phép engine biết khi nào có thể dọn state của dữ liệu cũ và loại bỏ dữ liệu đến quá trễ. | `transforms.py` đặt `.withWatermark("snapshot_ts", "10 minutes")` (hoặc `"event_ts"`) cho `station_status`, và `"1 hour"` cho `station_info` / `weather`. Khác với tumbling window tổng hợp trên Spark, dự án tính cửa sổ chênh lệch động `(window_start = event_ts - gap_seconds, window_end = event_ts)` giữa hai bản tin liên tiếp của cùng trạm trong `StatefulStationProcessor` & `ClickHouseSink.write_deltas()`. |
| **Checkpointing & Fault Tolerance** | Lưu offset đã đọc và trạng thái tính toán ra bộ nhớ bền vững để khởi động lại đúng điểm dừng khi crash. | Speed Layer có 2 checkpoint: Spark `checkpointLocation` (lưu Kafka offsets + Spark dedup state) và `station_state.json` (ghi atomic qua `.tmp` + `os.replace()`). Batch Layer dùng manual synchronous Kafka commit và Airflow `retries=2`. |
| **Idempotency & Deduplication** | Chạy lại cùng dữ liệu nhiều lần không tạo kết quả sai lệch hoặc bản ghi trùng lặp. | **4 tầng khử trùng**: (1) Poller bỏ qua nếu `last_updated` không đổi; (2) Spark `dropDuplicates` theo `(system_id, station_id, snapshot_ts/event_ts)` + kiểm tra `last_batch_id` & `event_ts < prev_dt` trong processor; (3) Batch `bronze_to_silver.py` sort + `drop_duplicates(keep="last")` và ghi đè `date=YYYY-MM-DD/data.parquet`; (4) ClickHouse dùng `ReplacingMergeTree(version_col)` kết hợp `uuid5` cho `alert_id`. |
| **Medallion Architecture (Bronze/Silver/Gold)** | Phân tầng chất lượng dữ liệu: Bronze (thô bất biến) $\rightarrow$ Silver (sạch, chuẩn hóa, dedup) $\rightarrow$ Gold (tổng hợp nghiệp vụ / báo cáo). | Triển khai rõ trong `batch/`: `bronze/<ds>/year/month/day/hour` giữ `raw_envelope` nguyên trạng; `silver/<ds>/date=` giữ bản ghi đã parse qua Pydantic & dedup + `silver/quarantine/`; `gold/dq_reports/date=` lưu báo cáo chất lượng. Phần Gold nghiệp vụ (`station_hourly`, `station_profile_24h`, `station_flow_batch`) mới dừng ở mức thư mục và DDL. |
| **Data Partitioning & Storage Design** | Chia nhỏ dữ liệu theo thời gian và khóa truy vấn để giảm I/O (Partition Pruning) và tối ưu nén cột. | Bronze chia nhỏ theo `year/month/day/hour` (Parquet Snappy); Silver/Gold chia theo `date=YYYY-MM-DD`. ClickHouse chia `PARTITION BY toYYYYMMDD(...)` cho bảng realtime có TTL 30 ngày, `toYYYYMM(...)` cho bảng ít dòng (`alerts_log`, `weather_latest`), dùng `LowCardinality` và `DoubleDelta + ZSTD(1)`. |
| **Monitoring & Observability** | Giám sát cả tầng hạ tầng/pipeline lẫn tầng dữ liệu nghiệp vụ. | Kết hợp `ConsoleBatchMetricsListener` (đếm `dropped_late`, `state_total`), `LatencyStats` (`p50/p95`), Grafana `system_status.json` (heartbeat lag, silent stations), 3 Grafana Alert Rules (`Rule A/B/C` $\rightarrow$ Telegram), và `data_quality.py` (`PASS/WARN/FAIL`). |
