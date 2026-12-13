# Quy Trình Xử Lý Thời Gian Thực (Speed Layer — Apache Spark Structured Streaming)

Speed Layer (`speed/`) thực hiện **Job A**, tiêu thụ liên tục dữ liệu từ Apache Kafka bằng **Spark Structured Streaming** (Apache Spark 3.5.3), xử lý dữ liệu đến trễ bằng Watermark, khử trùng lặp, tính toán luồng xe thuê/trả theo thời gian thực (`ΔBikes`), lọc nhiễu xe tải điều phối 3 tầng, phát hiện 4 loại cảnh báo trạng thái trạm và đẩy kết quả xuống ClickHouse / Console / JSONL kèm thống kê độ trễ End-to-End.

---

## 1. Cấu trúc Thư mục & Thành phần của `speed/`

| File | Vai trò chính |
| :--- | :--- |
| `speed/config.yaml` & `speed/lib/config.py` | Cấu hình dùng chung (`StreamingConfig`, `DeltaConfig`, `AlertsConfig`, `StorageConfig`), nạp từ YAML với parser fallback không phụ thuộc PyYAML. |
| `speed/jobs/cli.py` | Parse tham số CLI (`--kafka`, `--topic`, `--watermark`, `--watermark-mode`, `--trigger`, `--sink`, `--once`, `--disable-aux-streams`, v.v.) và ưu tiên biến môi trường (`CH_HOST`, `SPEED_SINK`, ...). |
| `speed/jobs/job_a_console.py` | Orchestrator chính (`run()`): khởi tạo `StatefulStationProcessor`, `Sink`, `SparkSession`, `ConsoleBatchMetricsListener` và chạy 3 streaming queries. |
| `speed/jobs/status_stream.py` | Luồng `job_a_station_status`: xử lý `station_status` $\rightarrow$ `station_status_rt`, `station_latest`, `station_flow_rt`, `alerts_log`. |
| `speed/jobs/info_stream.py` | Luồng `job_a_station_info`: xử lý `station_information` $\rightarrow$ cập nhật cache trong processor và ghi `dim_station`. |
| `speed/jobs/weather_stream.py` | Luồng `job_a_weather`: xử lý `weather` (`observed_only=True`) $\rightarrow$ ghi `weather_latest`. |
| `speed/lib/schemas.py` | Tự động chuyển đổi các Pydantic v2 models từ `common/envelope.py` sang PySpark `StructType` (`pydantic_to_spark_struct()`). |
| `speed/lib/spark_utils.py` | `build_spark_session()`, `read_kafka_topic()` (hỗ trợ `subscribePattern`), `configure_trigger()`, `ConsoleBatchMetricsListener`. |
| `speed/lib/transforms.py` | Các phép biến đổi Spark DataFrame: giải mã JSON envelope, kiểm tra `schema_version`, đặt **Watermark** và **Deduplicate**. |
| `speed/lib/processor.py` | `StatefulStationProcessor`: duy trì `StationState`, `station_info`, `weather_latest`, tính `ΔBikes` 3 tầng và đánh giá 4 loại cảnh báo + cooldown + lưu `station_state.json`. |
| `speed/lib/sinks.py` | `ConsoleSink`, `JsonlSink`, `ClickHouseSink`, `CompositeSink`, hàm `stamp_written_ts()` và `LatencyStats`. |
| `speed/scripts/replay_to_kafka.py` | Công cụ bơm các kịch bản test deterministic (`test-scenarios`, `delta-alert-scenarios`, `mock-files`) vào Kafka. |
| `speed/tests/` | Hiện **chỉ có `__init__.py` (chưa có file test nào)** dù `speed/README.md` đề cập lệnh chạy `pytest speed/tests/`. |

---

## 2. Cơ chế Khởi chạy & Điều phối Multi-Stream (`speed/jobs/job_a_console.py`)

Hàm `run(args)` điều phối tối đa 3 Structured Streaming queries trong cùng một `SparkSession` (`spark.sql.session.timeZone = "UTC"`, `spark.sql.shuffle.partitions = 4`):

1. **Chế độ liên tục mặc định (`--once` không bật)**:
   - Khởi chạy song song cả 3 queries: `job_a_station_info` (checkpoint `<checkpoint>/station_info`), `job_a_weather` (checkpoint `<checkpoint>/weather`), và `job_a_station_status` (checkpoint `<checkpoint>/station_status`).
   - Đợi bằng `spark.streams.awaitAnyTermination()`. Vì cả 3 stream cùng gọi vào một `StatefulStationProcessor` và một `ClickHouseSink` trên Driver, cả hai đối tượng này đều bảo vệ vùng găng bằng `threading.Lock()`.
2. **Chế độ chạy một lần (`--once`, dùng `trigger(availableNow=True)`)**:
   - **Điểm tinh tế trong thiết kế**: Khi chạy `--once`, `job_a_console.py` chạy và gọi `.awaitTermination()` cho `info_query` và `weather_query` **trước**, sau đó mới khởi chạy `status_query`. Điều này đảm bảo cache `processor.station_info` (tên trạm, sức chứa, cờ `is_charging`) đã được nạp đầy đủ trước khi `status_query` tính toán `capacity`, `station_name` và cảnh báo `LOW_BATTERY`.
3. **Chế độ đơn luồng (`--disable-aux-streams`)**: Chỉ chạy `status_query`.

---

## 3. Tự động sinh Schema & Spark Transformations (`schemas.py`, `transforms.py`)

### 3.1. Sinh Spark Schema từ Pydantic (`speed/lib/schemas.py`)
Thay vì định nghĩa trùng lặp schema ở nhiều nơi, hàm `pydantic_to_spark_struct(model_cls)` duyệt `model_cls.model_fields`:
- Ánh xạ `str` $\rightarrow$ `StringType()`, `int` $\rightarrow$ `IntegerType()`, `float` $\rightarrow$ `DoubleType()`, `bool` $\rightarrow$ `BooleanType()`, `list[T]` $\rightarrow$ `ArrayType(...)`, `dict` $\rightarrow$ `MapType(StringType(), StringType())`.
- **Chi tiết xử lý timestamp**: Kiểu `datetime` được ánh xạ thành `StringType()` trước khi dùng `F.from_json()`, sau đó `transforms.py` mới gọi `F.to_timestamp(...)`. Lý do (được ghi rõ trong comment code): chuỗi ISO-8601 từ các nguồn có độ chính xác microsecond khác nhau (`.ffffffZ` vs `Z`), parse qua `StringType` rồi `to_timestamp()` giúp Spark không làm null toàn bộ struct nếu khác format dấu thập phân giây.

### 3.2. Decode Envelope, Watermarking & Deduplication (`speed/lib/transforms.py`)

1. **`_parse_envelope_base()`**:
   - Parse `value` từ Kafka (binary) thành chuỗi JSON bằng `F.from_json(F.col("value").cast("string"), schema)`.
   - Giữ lại `kafka_partition` và `kafka_offset` nếu có.
   - Lọc 3 điều kiện: `env IS NOT NULL`, major version của `env.schema_version` bằng `ENVELOPE_MAJOR_VERSION` (`"1"`), và `env.record_type` thuộc tập cho phép (ví dụ `("station_status", "station.status")`).
2. **Xử lý `station_status` (`parse_station_status_envelope`, `dedup_and_watermark_station_status`)**:
   - Tạo cột `ingest_ts = coalesce(to_timestamp(payload.ingest_ts), to_timestamp(env.fetched_at), to_timestamp(payload.snapshot_ts))`.
   - Tạo cột `event_ts = coalesce(last_reported, snapshot_ts)` để không bị rớt các trạm có `last_reported = null` (hiện tượng thực tế ở feed Citi Bike & Bixi).
   - **Hai chế độ Watermark** (`watermark_delay` mặc định `"10 minutes"` trong `speed/config.yaml`):
     - `watermark_mode = "snapshot_ts"` *(mặc định)*: `.withWatermark("snapshot_ts", watermark_delay).dropDuplicates(["system_id", "station_id", "snapshot_ts"])`. Cách này giúp các trạm ít hoạt động (có `last_reported` cũ hơn 10 phút nhưng vẫn xuất hiện trong snapshot mới) không bị watermark loại bỏ khi poll live GBFS.
     - `watermark_mode = "last_reported"`: `.withWatermark("event_ts", watermark_delay).dropDuplicates(["system_id", "station_id", "event_ts"])`. Dùng khi muốn lọc chặt bản tin trễ theo thời điểm trạm tự báo cáo.
3. **Xử lý `station_information` & `weather`**:
   - `parse_station_info_envelope()` + `dedup_and_watermark_station_info()`: watermark `"1 hour"` trên `event_ts = coalesce(updated_at, fetched_at)`, dedup theo `["system_id", "station_id", "event_ts"]`.
   - `parse_weather_envelope(observed_only=True)` + `dedup_and_watermark_weather()`: chỉ lấy bản ghi `data_type == "observed"`, watermark `"1 hour"` trên `event_ts = coalesce(observed_at, fetch_time, fetched_at)`, dedup theo `["location_id", "event_ts"]`.

---

## 4. Bộ Xử Lý Stateful (`speed/lib/processor.py`: `StatefulStationProcessor`)

Mỗi micro-batch từ `foreachBatch` gọi `batch_df.persist()`, `batch_df.collect()`, rồi đưa list dict về `StatefulStationProcessor` trên Spark Driver (với `threading.Lock()`).

### 4.1. Chống xử lý trùng Batch & Out-of-order nội bộ
- Kiểm tra `last_batch_id` (hoặc `last_info_batch_id`, `last_weather_batch_id`): nếu `batch_id` bằng lần xử lý trước (do Spark retry micro-batch sau lỗi) thì bỏ qua ngay, đảm bảo **idempotency** cho trạng thái Python.
- Trong `_process_status_batch_unlocked()`, toàn bộ các dòng trong batch được sắp xếp theo `(system_id, station_id, event_ts, snapshot_ts)`.
- So sánh với `StationState` hiện tại:
  - Nếu `event_ts < prev_dt`: bỏ qua (bản tin cũ hơn trạng thái đã ghi nhận).
  - Nếu `event_ts == prev_dt` và `snapshot_ts <= prev_snap_dt`: bỏ qua. Nếu `snapshot_ts > prev_snap_dt`, đánh dấu `same_event_newer_snapshot = True` (dùng để cập nhật trạng thái mất kết nối dù `last_reported` đứng yên).

### 4.2. Thuật toán tính `ΔBikes` & Lọc Nhiễu 3 Tầng (`_compute_delta_record()`)
Khi `prev_bikes` tồn tại và `raw_delta = bikes - state.prev_bikes != 0`, hệ thống tính biến thiên và phân loại theo 3 tầng:

```mermaid
flowchart TD
    IN["raw_delta = bikes(t) - bikes(t-1) != 0"] --> T1{"Tầng 1 (inactive_or_gap):<br/>Trạm đóng/not installed/cap=0<br/>HOẶC gap > max_gap_seconds (1800s)<br/>HOẶC raw_delta + disabled_delta == 0?"}
    T1 -->|Đúng| OUT_ZERO["is_rebalance = 0<br/>rent_delta = 0, return_delta = 0<br/>(Chỉ ghi nhận sự kiện reset/hỏng khóa)"]
    T1 -->|Sai| T2{"Tầng 2 (Rebalance Truck trong gap <= 300s):<br/>|raw_delta| > 15<br/>HOẶC đầy >= 70% tụt >= 50% (ít nhất 6 xe)<br/>HOẶC vơi <= 30% tăng >= 50% chỗ trống (ít nhất 6 xe)?"}
    T2 -->|Đúng| REBAL["is_rebalance = 1<br/>rent_delta = 0, return_delta = 0<br/>(Không đẩy vào station_flow_rt)"]
    T2 -->|Sai| T3["Tầng 3 (Nhu cầu người dùng thực):<br/>is_rebalance = 0<br/>rent_delta = max(-raw_delta, 0)<br/>return_delta = max(raw_delta, 0)"]
```

> Lưu ý: Chỉ những `DeltaRecord` thỏa `is_rebalance == 0 and (rent_delta > 0 or return_delta > 0)` mới được `ClickHouseSink.write_deltas()` ghi vào bảng `bigdata.station_flow_rt`.

### 4.3. Hệ thống 4 Cảnh Báo & Cooldown (`_evaluate_station_alerts()`)
Mỗi bản ghi cập nhật qua kiểm tra 4 điều kiện (nếu `is_installed == True` và `curr_cap > 0`):

| `alert_type` | `severity` | Điều kiện kích hoạt (mặc định từ `speed/config.yaml`) | Cơ chế hồi phục (`is_active = 0` / `resolved = 1`) |
| :--- | :--- | :--- | :--- |
| **`EMPTY`** | `warning` | `is_renting` và `num_bikes_available <= 2` liên tục `consecutive_cycles = 3` chu kỳ (`empty_streak >= 3`). | Khi hết thỏa điều kiện (`bikes > 2` hoặc ngừng thuê) và từng có trong `state.active_alerts`. |
| **`FULL`** | `warning` | `is_returning` và `num_docks_available <= 2` liên tục `consecutive_cycles = 3` chu kỳ (`full_streak >= 3`). | Khi hết thỏa điều kiện (`docks > 2` hoặc ngừng trả). |
| **`DISCONNECTED`** | `critical` | `last_reported is None` HOẶC `(snapshot_ts - last_reported) > 300s` (`disconnected_seconds`). Ngoài ra, cuối mỗi batch có vòng lặp **Batch-level scan** kiểm tra mọi trạm đang trong `self.states` mà vắng mặt trong batch quá `batch_max_event_ts - prev_event_ts > 300s`. | Khi trạm gửi lại bản tin có `last_reported` mới hợp lệ (`gap <= 300s`). |
| **`LOW_BATTERY`** | `warning` | `battery_pct <= 20.0%` (trong `extra`), HOẶC cờ `extra.low_battery = true`, HOẶC trạm không sạc (`is_charging=False`) có `ebikes` tụt từ `> 0` về `0`. | Khi không còn yếu pin; riêng trường hợp tụt e-bike về 0 thì chỉ resolve khi `ebikes > 0`. |

- **Per-station Cooldown**: Nếu trạm đã phát bất kỳ alert nào trong vòng `cooldown_seconds = 900s` (15 phút), alert mới kích hoạt sẽ bị nén (không spam); tuy nhiên cảnh báo hồi phục (`resolved`) vẫn được phát.
- **Định dạng đầu ra Alert**: Mỗi `AlertRecord` dựng sẵn chuỗi `telegram_html` trong JSON `details` và được append ngay vào `speed/logs/alerts_log.jsonl` bởi `_append_alerts_log()`, đồng thời truyền cho Sink ghi vào bảng `bigdata.alerts_log`.

### 4.4. Checkpointing & Phục hồi lỗi (Fault Tolerance)
Speed Layer có **hai lớp checkpoint song song**:
1. **Spark Checkpoint (`checkpointLocation`)**: Lưu Kafka offsets (`offsets/`), commit log (`commits/`), và state store của phép `dropDuplicates` theo watermark (`state/`).
2. **Application State (`<checkpoint>/station_state.json`)**: Lưu `last_batch_id`, `last_info_batch_id`, `last_weather_batch_id`, danh sách `StationState` (`prev_bikes`, `empty_streak`, `full_streak`, `active_alerts`, `last_alert_ts`...), `station_info` cache, và `weather_latest`. File được ghi **atomic** bằng cách viết ra `station_state.tmp` rồi gọi `os.replace(tmp_path, target)`.

---

## 5. Tầng Đầu Ra & Đo Độ Trễ (`speed/lib/sinks.py`)

`build_sink()` hỗ trợ 5 chế độ: `console`, `jsonl`, `clickhouse`, `both` (ClickHouse + Console — mặc định), `all` (ClickHouse + JSONL + Console):
- **`stamp_written_ts()`**: Gắn `written_ts` (UTC ISO-8601 ms) trước khi ghi, tính độ trễ End-to-End cho từng bản ghi: `latency_ms = written_ts - ingest_ts`, tổng hợp thành `LatencyStats(count, min_ms, p50_ms, p95_ms, max_ms)` và log ra console.
- **`ClickHouseSink`**: Bảo vệ bằng `threading.Lock()` (do 3 stream gọi đồng thời), tự động chạy DDL từ `serving/clickhouse/init/*.sql` khi khởi tạo (`auto_init=True`), và retry tối đa 5 lần với exponential backoff (`1s, 2s, 4s, 8s, 16s`).

---

## 6. Sơ đồ Luồng Xử Lý Speed Layer (Mermaid)

```mermaid
flowchart TB
    K["Apache Kafka<br/>(station.status, station.info, weather)"] --> RS["read_kafka_topic()<br/>subscribePattern Regex"]
    RS --> PARSE["parse_*_envelope()<br/>from_json + check schema_version v1"]
    PARSE --> WM["dedup_and_watermark_*()<br/>Watermark 10m (status) / 1h (info, weather)<br/>+ dropDuplicates"]
    WM --> FB["writeStream.foreachBatch()<br/>trigger(5s) / availableNow=True"]

    subgraph Driver["Spark Driver (StatefulStationProcessor + Lock)"]
        FB --> COLL["batch_df.collect()"]
        COLL --> CHECK_ID{"batch_id == last_batch_id?"}
        CHECK_ID -->|Trùng| SKIP["Bỏ qua (Idempotent)"]
        CHECK_ID -->|Mới| SORT["Sort theo (system_id, station_id, event_ts)"]
        SORT --> ST_RT["Tạo StationStatusRtRecord"]
        SORT --> DELTA["_compute_delta_record()<br/>Lọc nhiễu 3 tầng -> DeltaRecord"]
        SORT --> ALERT["_evaluate_station_alerts()<br/>4 Flags + Cooldown 15m -> AlertRecord"]
        SORT --> SCAN["Batch-level Scan<br/>Trạm mất tin > 300s -> DISCONNECTED"]
        ALERT & SCAN --> LOGF["Append speed/logs/alerts_log.jsonl"]
        ST_RT & DELTA & ALERT & SCAN --> SAVE["Atomic Save: station_state.json"]
    end

    SAVE --> SINK["CompositeSink (stamp_written_ts + LatencyStats)"]
    SINK --> CH["ClickHouseSink (HTTP :8123)<br/>dim_station, station_latest, station_status_rt,<br/>station_flow_rt, alerts_log, weather_latest"]
    SINK --> CON["ConsoleSink / JsonlSink"]
```
