# Quy Trình Giám Sát & Cảnh Báo (Monitoring & Observability Workflow)

Hệ thống giám sát và khả năng quan sát (Monitoring & Observability) được triển khai trên nhiều tầng: **Grafana Dashboards + Unified Alerting**, **Telegram Bot Notifications**, **Spark Streaming Metrics & Latency Tracking**, và **Batch Data Quality Reports**.

---

## 1. Kiến trúc Grafana Provisioning (`serving/grafana/`)

Trong `docker-compose.yml`, container `grafana` (`grafana/grafana:11.2.0`, cổng `3000`) tự động cài plugin `grafana-clickhouse-datasource` và nạp cấu hình dưới dạng Infrastructure-as-Code từ `./serving/grafana/provisioning`:

1. **Datasource (`serving/grafana/provisioning/datasources/clickhouse.yml`)**:
   - Tên: `ClickHouse`, `uid: clickhouse-ds`, loại `grafana-clickhouse-datasource`, `isDefault: true`.
   - Kết nối qua HTTP tới `server: clickhouse`, `port: 8123`, `defaultDatabase: bigdata`, xác thực bằng `${CH_USER}` / `${CH_PASSWORD}`.
2. **Dashboards Provisioning (`serving/grafana/provisioning/dashboards/dashboards.yml`)**:
   - Tự động quét thư mục `/etc/grafana/dashboards` (mount từ `./serving/grafana/dashboards`) mỗi `updateIntervalSeconds: 30`.
   - Mặc định `GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH` trỏ tới `/etc/grafana/dashboards/my-dashboard.json`.
3. **Alerting Provisioning (`serving/grafana/provisioning/alerting/`)**:
   - `contactpoints.yaml`: Định nghĩa kênh `telegram-bigdata` (`type: telegram`, `parse_mode: HTML`, `bottoken: ${TELEGRAM_BOT_TOKEN}`, `chatid: "${TELEGRAM_CHAT_ID}"`).
   - `policies.yaml`: Notification policy định tuyến các alert có nhãn `team = bigdata`.
   - `rules.yaml`: Định nghĩa 3 Alert Rules chạy trực tiếp trên ClickHouse datasource.

---

## 2. Chi tiết 3 Dashboard Giám Sát

### 2.1. `my-dashboard.json` (Default Home Dashboard — `uid: cg5lkc14qsqo0f`)
Dashboard vận hành tổng thể tình trạng xe đạp tại các trạm, có biến lọc template `$system_id` (`SELECT DISTINCT system_id FROM bigdata.station_latest`):

| Panel ID | Loại (`type`) | Bảng ClickHouse & Kỹ thuật Query | Nội dung hiển thị |
| :---: | :--- | :--- | :--- |
| **1** | `geomap` | `station_latest` (dùng `argMax` theo `event_ts`) `INNER JOIN` `dim_station` (dùng `argMax` theo `updated_at`) | Bản đồ vị trí (`lat`, `lon`) toàn bộ trạm, kèm `bikes`, `docks`, `capacity`, và `fill_ratio = bikes / capacity`. |
| **2** | `timeseries` | Join `station_latest` & `dim_station`, lọc `WHERE l.bikes = 0 OR l.docks = 0` | Top 20 trạm đang cạn xe hoặc đầy bãi. |
| **3** | `barchart` | `bigdata.station_flow_rt FINAL` (`$__timeFilter(window_start)`) | Top 10 trạm có tổng biến động `abs(total_net)` lớn nhất (`bikes_in`, `bikes_out`, `net_flow`). |
| **4** | `heatmap` | `bigdata.station_flow_rt FINAL` nhóm theo `$__timeInterval(window_start)` | Bản đồ nhiệt lưu lượng `bikes_out` của Top 20 trạm thuê nhiều nhất. |

### 2.2. `system_status.json` (`System Status` — `uid: bg5nmqohf11c0e`)
Dashboard theo dõi sức khỏe kỹ thuật (System Health) của pipeline realtime:

| Panel ID | Tiêu đề | Loại | Truy vấn thực tế |
| :---: | :--- | :--- | :--- |
| **1** | Tổng thể | `stat` | Đếm alert chưa resolved trong 15 phút gần nhất trên `bigdata.alerts_log` (`critical=2`, `warning=1`, bình thường `0`). |
| **2** | Trạng thái theo hệ thống | `state-timeline` | Trạng thái severity cao nhất theo thời gian (`$__timeInterval(ts)`) của từng `system_id` trong `bigdata.alerts_log`. |
| **3** | Độ trễ dữ liệu realtime | `stat` | `dateDiff('second', max(ingest_ts), now()) AS lag_seconds` trên `bigdata.station_status_rt` (trong 1 giờ qua). |
| **4** | Số trạm đang hoạt động | `gauge` | `countIf(is_installed = 1 AND is_renting = 1) AS active` trên `bigdata.station_latest FINAL`. |
| **5** | Trạm không báo cáo hơn 30 phút | `table` | Liệt kê Top 50 trạm có `event_ts < now() - INTERVAL 30 MINUTE` trên `bigdata.station_latest FINAL`. |

### 2.3. `trang_thai.json` (`Trạng thái hệ thống` — `uid: dg5nkzqw8xxj4c`)
Dashboard chuyên sâu phân tích cảnh báo, có 2 biến lọc `$system` và `$severity` lấy từ `bigdata.alerts_log`:

| Panel ID | Tiêu đề | Loại | Truy vấn thực tế |
| :---: | :--- | :--- | :--- |
| **1** | Critical đang mở | `stat` | `uniqExact(system_id, station_id)` các alert `critical` chưa resolved trong 1 giờ qua. |
| **2** | Alert theo thời gian | `timeseries` | Số lượng alert theo `severity` và `$__timeInterval(ts)`. |
| **3** | Theo loại alert | `barchart` | Phân bố theo `alert_type` (`EMPTY`, `FULL`, `DISCONNECTED`, `LOW_BATTERY`, ...). |
| **4** | Top trạm lỗi | `bargauge` | Top 10 `station_id` phát sinh nhiều alert nhất. |
| **5** | Danh sách mới nhất | `table` | 100 bản ghi alert mới nhất kèm `metric_value`, `threshold`, `message`, `resolved`. |

---

## 3. Cơ chế Cảnh báo Đa tầng (Multi-Layer Alerting)

```mermaid
flowchart LR
    subgraph L1["Tầng 1: Speed Layer (Spark Processor)"]
        P["StatefulStationProcessor<br/>EMPTY / FULL / DISCONNECTED / LOW_BATTERY<br/>+ Cooldown 15p"]
        LOG["speed/logs/alerts_log.jsonl<br/>(chứa details.telegram_html)"]
        CH_A[("bigdata.alerts_log")]
        P --> LOG
        P -->|ClickHouseSink| CH_A
    end

    subgraph L2["Tầng 2: Grafana Unified Alerting"]
        RA["Rule A (1m, for 2m)<br/>Critical chưa resolved > 0"]
        RB["Rule B (1m, for 5m)<br/>Heartbeat lag > 600s / NoData"]
        RC["Rule C (5m, for 10m)<br/>Trạm offline > 20%"]
        CP["Contact Point:<br/>telegram-bigdata"]
        CH_A --> RA
        CH_S[("station_status_rt")] --> RB
        CH_L[("station_latest FINAL")] --> RC
        RA & RB & RC --> CP
    end

    subgraph L3["Tầng 3: Airflow Batch Alerting"]
        DAG["daily_batch_dag.py<br/>notify_task_failure()"]
    end

    TG["Telegram Bot API<br/>(TELEGRAM_BOT_TOKEN / CHAT_ID)"]
    CP --> TG
    DAG -->|HTTPS POST sendMessage| TG
```

### 3.1. Ba Alert Rules trong Grafana (`serving/grafana/provisioning/alerting/rules.yaml`)
1. **`Rule A: có alert critical chưa resolved`** (Group `alerts_log_1m`, chu kỳ kiểm tra `1m`, `for: 2m`):
   - Truy vấn `bigdata.alerts_log` trong 10 phút qua (`severity = 'critical' AND resolved = 0`). Nếu `max > 0` kéo dài 2 phút $\rightarrow$ gửi `telegram-bigdata`.
2. **`Rule B: pipeline realtime ngừng cập nhật (heartbeat)`** (Group `alerts_log_1m`, chu kỳ `1m`, `for: 5m`, `noDataState: Alerting`):
   - Tính `dateDiff('second', max(ingest_ts), now()) AS lag_seconds` trên `bigdata.station_status_rt`. Nếu `lag_seconds > 600` hoặc không có dữ liệu (`NoData`) kéo dài 5 phút $\rightarrow$ gửi `telegram-bigdata`.
3. **`Rule C: tỷ lệ trạm không hoạt động tăng cao`** (Group `alerts_log_5m`, chu kỳ `5m`, `for: 10m`):
   - Tính `100 * countIf(is_renting = 0 OR is_installed = 0) / count()` trên `bigdata.station_latest FINAL`. Nếu vượt `20%` kéo dài 10 phút $\rightarrow$ gửi `telegram-bigdata`.

> **Chi tiết kỹ thuật cần lưu ý trong mã nguồn**:
> `speed/lib/processor.py` có hàm `build_telegram_html()` dựng sẵn nội dung HTML Telegram rất chi tiết đặt trong trường `details` của `AlertRecord`, và ghi ra `speed/logs/alerts_log.jsonl`. Tuy nhiên, `ClickHouseSink.write_alerts()` chỉ trích `message`, `metric_value`, `threshold` để ghi vào bảng `bigdata.alerts_log` (vì DDL bảng `alerts_log` không có cột `details` hay `telegram_html`), và **Speed Layer không gọi trực tiếp Telegram API**. Việc gửi tin nhắn Telegram thực tế được thực hiện qua **Grafana Alerting** (`rules.yaml` $\rightarrow$ `contactpoints.yaml`) cho luồng Realtime và qua **Airflow `notify_task_failure()`** cho luồng Batch.

---

## 4. Observability cấp Ứng dụng (Spark Metrics, Latency & Data Quality)

1. **Spark Streaming Progress (`ConsoleBatchMetricsListener` trong `speed/lib/spark_utils.py`)**:
   - Lắng nghe sự kiện `onQueryProgress` của Spark Structured Streaming, log ra mỗi micro-batch:
     `[Batch #N] input=... | output=... | state_total=... | state_updated=... | dropped_late=... | watermark=...`
   - Giúp theo dõi tức thời số bản ghi bị loại do trễ watermark (`dropped_late`) và kích thước state store nội tại của Spark (`state_total`).
2. **End-to-End Latency Tracking (`LatencyStats` trong `speed/lib/sinks.py`)**:
   - Ở mỗi sink (`ConsoleSink`, `JsonlSink`, `ClickHouseSink`, `CompositeSink`), hàm `stamp_written_ts()` tính hiệu số `written_ts - ingest_ts` (millisecond) trên toàn bộ bản ghi trong micro-batch và xuất các phân vị `min`, `p50`, `p95`, `max`.
   - Spark Web UI còn được mở tại cổng `4040` (`spark-speed`) và `8085` (`spark-master`).
3. **Batch Data Quality Observability (`batch/data_quality.py`)**:
   - Đánh giá sức khỏe dữ liệu hằng ngày qua các chỉ số `schema_valid_rate`, `duplicate_rate`, `station_coverage_rate`, `missing_hours_utc`, `stale_stations_count`, `weather_gaps`, gắn cờ `PASS`/`WARN`/`FAIL` tại `data/gold/dq_reports/date=YYYY-MM-DD/`.
