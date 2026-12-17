# Serving layer

Lưu Batch view và Real-time view trong ClickHouse, ghép chúng bằng Query fusion, phục vụ dashboard Grafana
và cảnh báo Telegram. Báo cáo chi tiết: [`docs/report_serving.md`](../docs/report_serving.md).

| Thư mục | Nội dung |
|---|---|
| `clickhouse/init/` | DDL (`010_realtime`, `020_batch`, `030_ml`, `040_serving`). Các layer khác xem schema bảng của mình ở đây |
| `libs/ch_writer/` | Thư viện ghi ClickHouse dùng chung (retry, buffer, Spark `foreachBatch`, watermark) |
| `boostrap/` | `load_dim_station.py` (nạp trạm và gán quận), `district.py`, `reset_db.py` |
| `monitoring/metrics_exporter.py` | Thu Kafka offset/lag và chỉ số chu kỳ của Job A vào `pipeline_metrics` |
| `benchmark/bench_queries.py` | Đo thời gian truy vấn dashboard trên dữ liệu giả lập (database `bigdata_bench`) |
| `grafana/` | Datasource, 5 dashboard, cảnh báo Telegram, `entrypoint.sh` |
| `tests/` | `test_serving_units.py` (không cần ClickHouse), `mock_bikeshare.py` (sinh dữ liệu giả cho dashboard) |

## Chạy

```bash
docker compose up -d            # ClickHouse, serving-init (DDL + dim_station), serving-metrics, Grafana...
# Grafana: http://localhost:3000 (GF_USER / GF_PASSWORD trong .env, mặc định admin/admin)
# .env cần TELEGRAM_BOT_TOKEN và TELEGRAM_CHAT_ID
```

Chạy tay từ thư mục gốc repo (cần `pip install -r serving/requirements.txt`):

```bash
# Áp DDL (khi volume ClickHouse đã tồn tại, init script của Docker không chạy lại)
python -m serving.libs.ch_writer.ch_writer serving/clickhouse/init

# Nạp dim_station từ static_data/*.jsonl và gán quận cho mọi trạm
python -m serving.boostrap.load_dim_station
python -m serving.boostrap.load_dim_station --districts-only   # chỉ gán quận (trạm mới do Speed ghi vào)

# Thu chỉ số giám sát một lần (bình thường do service serving-metrics chạy liên tục)
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m serving.monitoring.metrics_exporter --once

# Đo truy vấn: sinh 4.000 trạm x 7 ngày vào bigdata_bench, ghi kết quả và đẩy lên dashboard Giám sát
python -m serving.benchmark.bench_queries --stations 4000 --days 7 --out docs/serving_benchmark.md --publish
python -m serving.benchmark.bench_queries --drop                # xóa database bench

# Test
python -m pytest serving/tests/test_serving_units.py -q
```

## Query fusion

```sql
-- Trước mốc T: Batch view. Từ mốc T: Real-time view. Cột source cho biết dòng lấy từ đâu.
SELECT hour_ts, source, sum(bikes_out) AS rentals
FROM bigdata.v_station_flow_hourly(t_from = '2026-12-10 00:00:00', t_to = '2026-12-17 00:00:00')
GROUP BY hour_ts, source ORDER BY hour_ts;
```

# Hướng Dẫn Nhanh Grafana & ClickHouse

## 1. Khởi chạy & Đăng nhập Grafana

1. Khởi động container tại thư mục dự án:
   ```bash
   docker compose up -d
   ```
2. Truy cập `http://localhost:3000` và đăng nhập bằng `GF_USER` / `GF_PASSWORD` trong file `.env` (mặc định: `admin` / `admin`).

---

## 2. Kết nối ClickHouse (Data Source)

1. Vào **Connections** > **Data sources** > **Add new data source** > chọn **ClickHouse**.
2. Điền thông số kết nối (môi trường Docker):
   * **Server address:** `clickhouse` *(tên service trong `docker-compose.yml`, không ghi `http://` hay port)*
   * **Server port:** `8123` *(hoặc `9000`)*
   * **Protocol:** `HTTP` *(nếu port `8123`)* hoặc `Native` *(nếu port `9000`)*
   * **Username:** `bigdata` *(hoặc `CH_USER` trong `.env`)*
   * **Password:** `bigdata123` *(hoặc `CH_PASSWORD` trong `.env`)*
   * **Default database:** Tên database dự án
3. Bấm **Save & test** $\rightarrow$ Thấy thông báo xanh *"Data source is working"* là xong.

---

## 3. Tạo Dashboard & Biểu đồ

1. Vào **Dashboards** > **New** > **New dashboard** > **+ Add visualization** > chọn **ClickHouse**.
2. Chuyển chế độ truy vấn sang **SQL Editor** (góc trên bên phải khung truy vấn) và nhập câu lệnh SQL:
   ```sql
   SELECT
       $__timeInterval(timestamp) AS time,
       entity_id,
       avg(metric_value) AS value
   FROM database_name.table_name
   WHERE $__timeFilter(timestamp)
   GROUP BY time, entity_id
   ORDER BY time ASC
   ```
3. Bấm **Run query**, chọn kiểu biểu đồ ở cột bên phải (**Time series**, **Geomap**, **Table**...), đặt **Title**, rồi bấm **Apply**.
4. Chọn khung thời gian và chu kỳ tự động làm mới (**Auto-refresh**: `5s`, `10s`) ở góc trên bên phải Dashboard $\rightarrow$ bấm biểu tượng **Save dashboard** (hình đĩa mềm) để lưu.
