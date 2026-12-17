# Báo cáo phần Serving layer và Dashboard

Người phụ trách: Trần Đức Thái. Phạm vi theo kế hoạch: SRV-T1 đến SRV-T8.

## 1. Vai trò trong kiến trúc Lambda

Serving layer là nơi hai nhánh của kiến trúc Lambda gặp nhau. Nhánh Batch (Spark, Airflow, chạy hằng ngày) ghi **Batch view** chính xác nhưng trễ. Nhánh Speed (Job A, Spark Structured Streaming) ghi **Real-time view** mới nhưng tạm thời. Serving lưu cả hai trong ClickHouse, ghép chúng lại khi truy vấn (Query fusion), rồi phục vụ ba nhóm người dùng:

- **Dashboard Grafana:** trạng thái trạm, lưu lượng thuê/trả, thống kê theo quận, giám sát pipeline.
- **Cảnh báo Telegram:** trạm cạn xe hoặc đầy chỗ, pipeline ngừng cập nhật.
- **ML Module (để sau):** bảng `forecast_rt`, `station_cluster_batch`, `model_metrics` đã có sẵn.

```
Kafka ──► Job A (Speed) ──► station_latest, station_status_rt, station_flow_rt, alerts_log, weather_latest ─┐
   │                                                                                                    ├─► ClickHouse ─► Grafana ─► Telegram
   └────► Job C ─► Bronze ─► Silver ─► Gold ─► gold_to_clickhouse ─► station_flow_batch, batch_watermark ─┘
```

## 2. Lưu trữ trên ClickHouse

Toàn bộ DDL nằm trong `serving/clickhouse/init/`. Container ClickHouse tự chạy các file này khi khởi tạo volume lần đầu, và service `serving-init` chạy lại chúng ở mỗi lần khởi động. Mọi câu lệnh đều dùng `IF NOT EXISTS` hoặc `OR REPLACE`, nên chạy lại bao nhiêu lần cũng an toàn.

| File | Nội dung |
|---|---|
| `010_realtime.sql` | `dim_station`, `station_latest`, `station_status_rt`, `station_flow_rt`, `alerts_log`, `weather_latest` |
| `020_batch.sql` | `station_flow_batch` (Batch view theo trạm và giờ), `batch_watermark` (mốc T) |
| `030_ml.sql` | `forecast_rt`, `station_cluster_batch`, `model_metrics` |
| `040_serving.sql` | `station_district`, `v_dim_station`, `pipeline_metrics`, MV `station_flow_hourly_rt`, `v_batch_watermark`, `v_station_flow_hourly` (Query fusion) |

Các quyết định thiết kế chính:

- **`ReplacingMergeTree` cho mọi bảng có thể bị ghi lặp.** Lý do là Spark replay sau khi khởi động lại, và Batch có thể chạy lại một ngày. Bản ghi trùng khóa `ORDER BY` được giữ bản mới nhất theo cột phiên bản (`ingest_ts`, `computed_at`, `updated_at`). Truy vấn cần số chính xác thì dùng `FINAL`.
- **Partition theo ngày và TTL cho bảng tần suất cao.** `station_status_rt` và `station_flow_rt` giữ 30 ngày, `alerts_log` giữ 90 ngày, `pipeline_metrics` giữ 30 ngày. Batch view không có TTL vì là dữ liệu tổng hợp lâu dài.
- **Kiểu dữ liệu.** `LowCardinality(String)` cho các cột ít giá trị (`system_id`, `alert_type`, `severity`). `CODEC(DoubleDelta, ZSTD)` cho cột thời gian tăng đều.
- **Quận tách ra bảng `station_district` thay vì thêm cột vào `dim_station`.** Speed (info_stream) cũng ghi `dim_station`, và bản ghi mới của nó không có quận, nên sẽ ghi đè mất quận nếu để chung bảng. View `v_dim_station` ghép hai bảng lại.

### Gán quận (SRV-T2)

`serving/boostrap/district.py` gán quận cho từng trạm theo thứ tự ưu tiên:

1. Tên trạm có tiền tố quận, như trạm Lime `[Bronx] ...`.
2. `region_id` của Citi Bike: 70 là Jersey City, 311 là Hoboken.
3. Tọa độ, so với các đường ranh giới gần đúng: sông Hudson, East River, Harlem River, Newtown Creek.

Kiểm tra trên 1.143 trạm Lime có sẵn nhãn quận, cách dựa vào tọa độ đúng **99,7%**. Kết quả cho 3.665 trạm hiện có:

| Quận | Bronx | Queens | Brooklyn | Manhattan | Jersey City | Hoboken | New Jersey | Không rõ |
|---|---|---|---|---|---|---|---|---|
| Số trạm | 1.097 | 893 | 883 | 682 | 78 | 28 | 3 | 1 |

## 3. Query fusion (SRV-T6)

Batch layer ghi Batch view theo giờ vào `station_flow_batch`, kèm **mốc T** trong `batch_watermark`. Mốc T bằng giờ cuối cùng mà Batch đã tính, cộng 1 giờ. View `v_station_flow_hourly` ghép hai nguồn theo từng hệ thống:

- **Giờ trước mốc T:** lấy từ `station_flow_batch FINAL`, đánh dấu `source = 'batch'`.
- **Giờ từ mốc T trở đi:** lấy `station_flow_rt FINAL` của Speed rồi gộp theo giờ, đánh dấu `source = 'realtime'`. Giờ được tính theo thời điểm sự kiện (`window_end`), giống cách Batch tính `hour_utc`.
- **Hệ thống chưa có mốc T:** chỉ có phần real-time, vì `LEFT JOIN` trả về mốc 1970.

View nhận tham số `t_from` và `t_to`, để ClickHouse đẩy khoảng thời gian xuống cả hai nhánh thay vì đọc hết bảng:

```sql
SELECT hour_ts, source, sum(bikes_out) AS rentals
FROM bigdata.v_station_flow_hourly(t_from = $__fromTime, t_to = $__toTime)
GROUP BY hour_ts, source
```

**Kiểm thử đúng sai** trên dữ liệu có đáp án biết trước:
- Batch có các giờ 00–05; mốc T đã được cập nhật hai lần, từ 02:00 lên 03:00.
- Real-time có các giờ 02–06, trong đó có một bản ghi bị ghi trùng.

Kết quả:
- View lấy các giờ 00–02 từ Batch và 03–06 từ Real-time, tức là dùng mốc T mới nhất.
- Bản ghi trùng chỉ được đếm một lần.
- Hệ thống chưa có mốc T chỉ có phần Real-time.

## 4. Dashboard và cảnh báo

| Dashboard | File | Nội dung |
|---|---|---|
| Real-time trạm xe (SRV-T3) | `my-dashboard.json` | Bản đồ mức lấp đầy trạm, heatmap lượt thuê theo trạm, top trạm lệch thuê/trả, bảng trạm hết xe hoặc hết chỗ |
| Trạng thái hệ thống, System Status (SRV-T4) | `trang_thai.json`, `system_status.json` | Danh sách cảnh báo, trạm lỗi nhiều nhất, trạm im lặng, độ trễ dữ liệu |
| Giám sát pipeline và chất lượng dữ liệu (SRV-T5) | `pipeline_monitoring.json` | Độ trễ ghi p50/p95, độ trễ đầu cuối của Job A, tỷ lệ message đúng schema, Kafka lag, thông lượng theo topic, số trạm báo cáo, thời gian truy vấn ClickHouse, kết quả đo truy vấn |
| Batch view và Query fusion (SRV-T6) | `batch_fusion.json` | Mốc T, lượt thuê theo giờ tách theo nguồn batch/realtime, lượt thuê/trả theo quận, hồ sơ theo giờ trong ngày (giờ New York), chỉ số nghẽn theo quận, top 15 trạm nghẽn |

**Chỉ số nghẽn** của một trạm là tỷ lệ thời gian trạm hết xe (không thuê được) cộng tỷ lệ thời gian trạm hết chỗ (không trả được). Hai tỷ lệ này lấy từ `empty_minutes` và `full_minutes` của Batch view.

**Cảnh báo Telegram (SRV-T4)** do Grafana alerting đảm nhận (`serving/grafana/provisioning/alerting/`):
- Rule A: có cảnh báo critical chưa được xử lý trong `alerts_log`.
- Rule B: pipeline real-time ngừng cập nhật (heartbeat).
- Rule C: tỷ lệ trạm không hoạt động tăng cao.

Grafana 11 tự đoán kiểu dữ liệu khi bung biến môi trường trong file provisioning, nên chat ID dạng số (ví dụ `-1001234567890`) bị đọc thành số và Grafana dừng ngay khi khởi động. `serving/grafana/entrypoint.sh` khắc phục bằng cách ghi sẵn chat ID vào file trước khi chạy Grafana.

**Giám sát (SRV-T5).** Service `serving-metrics` chạy `serving/monitoring/metrics_exporter.py`, mỗi 15 giây ghi vào `pipeline_metrics`:
- **Offset cuối của từng topic Kafka.** Dashboard dùng số này để tính thông lượng, và tính tỷ lệ đúng schema bằng 1 − (message vào DLQ / tổng message).
- **Kafka lag.** Spark không commit offset về Kafka, nên lag được tính bằng offset cuối trừ đi offset trong file checkpoint mới nhất của Spark.
- **Chỉ số từng chu kỳ của Job A**, đọc từ `speed/logs/metrics_log.jsonl`: tỷ lệ trạm báo cáo, độ trễ đầu cuối, số bản ghi hợp lệ.

## 5. Tối ưu và đo hiệu năng (SRV-T7)

**Cách đo.**
- Script: `python -m serving.benchmark.bench_queries`.
- Script sinh dữ liệu giả lập ngay trong ClickHouse, trong database riêng `bigdata_bench`, nên không đụng dữ liệu thật.
- Quy mô dữ liệu: 4.000 trạm, 7 ngày real-time (mỗi trạm một bản ghi mỗi 60 giây, tổng 40,3 triệu dòng `station_status_rt` và 10,2 triệu dòng `station_flow_rt`), cùng 30 ngày Batch view (2,9 triệu dòng).
- Mỗi truy vấn chạy 15 lần, tắt query cache.
- Kết quả đầy đủ ở `docs/serving_benchmark.md`.

**Các tối ưu đã áp dụng và tác dụng đo được:**

| Tối ưu | Trước | Sau | Ghi chú |
|---|---:|---:|---|
| MV `station_flow_hourly_rt` gộp real-time theo giờ (`AggregatingMergeTree`) | 450 ms | 20 ms | Nhanh hơn 23 lần, đọc ít hơn 15 lần (11,6 triệu xuống 0,77 triệu dòng) |
| Query fusion dạng view có tham số, đẩy khoảng thời gian xuống hai nhánh (7 ngày) | 225 ms | 127 ms | Đọc 1,4 triệu thay vì 5,2 triệu dòng |
| Chỉ số nghẽn: gộp theo trạm trước rồi mới JOIN với thông tin trạm (30 ngày) | 172 ms | 125 ms | |
| `do_not_merge_across_partitions_select_final` cho truy vấn `FINAL` | | | Không cải thiện trên ClickHouse 24.8, nên không áp dụng |

**Kết quả so với mục tiêu dưới 100 ms (p95):**
- **Đạt 8 trên 12 loại truy vấn** (tính theo bản tốt nhất của mỗi truy vấn): các truy vấn của dashboard real-time và giám sát (23–86 ms), chỉ số nghẽn 7 ngày (69 ms), và đọc cảnh báo (7 ms).
- **Chưa đạt (4 truy vấn):**
  - Query fusion theo giờ, 7 ngày: 147 ms.
  - Query fusion theo quận, 7 ngày: 154 ms.
  - Query fusion theo giờ, 30 ngày: 211 ms.
  - Chỉ số nghẽn, 30 ngày: 131 ms.

  Phần lớn thời gian của các truy vấn này nằm ở bước `FINAL` trên Batch view, khoảng 100 ms cho mỗi 3 triệu dòng. `FINAL` là cần thiết để không đếm trùng khi Batch chạy lại một ngày.

**Hướng cải thiện tiếp.**
- **Bật `use_query_cache` cho dashboard.** Dữ liệu batch chỉ đổi mỗi ngày một lần, nên các lần mở lại dashboard sẽ gần như tức thì.
- **Thêm bảng tổng hợp theo ngày cho Batch view.** Bảng này được làm mới sau mỗi lần nạp Batch, nhờ đó khoảng 30 ngày không phải `FINAL` trên dữ liệu theo giờ.

**Giới hạn của MV.** MV `station_flow_hourly_rt` cộng dồn mọi lần insert, nên bản ghi bị Speed ghi lặp cũng bị đếm lặp. Vì vậy Query fusion vẫn đọc `station_flow_rt FINAL` cho phần sau mốc T. MV chỉ dùng cho các biểu đồ xu hướng dài.

## 6. Lỗi đã phát hiện và sửa

| Lỗi | Hậu quả | Cách sửa |
|---|---|---|
| DDL đặt tên bảng `station_lastest` và `weather_lastest`, trong khi Speed, `ch_writer` và dashboard dùng `_latest` | Khi tạo lại database, Job A không ghi được dữ liệu, dashboard và cảnh báo heartbeat bị lỗi | Đổi tên trong DDL về `_latest`, thêm test kiểm tra tên bảng |
| `load_dim_station.py`: khối `try` nằm ngoài vòng lặp đọc dòng | Mỗi file chỉ nạp được dòng cuối, cả hệ thống chỉ có 2 trạm trong `dim_station` | Viết lại vòng lặp, nay nạp đủ 3.665 trạm |
| Compose gọi `serving/Dockerfile`, file thật tên `serving/dockerfile` | `docker compose build` lỗi trên Linux | Đổi tên file thành `Dockerfile` |
| Chat ID Telegram dạng số | Grafana dừng khi khởi động | `serving/grafana/entrypoint.sh` |

## 7. Ảnh cho báo cáo và slide

Chụp từ hệ thống đang chạy với dữ liệu thật (`docker compose up -d`, mở `http://localhost:3000`):

1. Real-time trạm xe: bản đồ mức lấp đầy (phóng vào Manhattan) và heatmap lượt thuê.
2. Batch view và Query fusion: biểu đồ lượt thuê theo giờ thấy rõ chỗ nối giữa batch và realtime tại mốc T, cùng biểu đồ theo quận.
3. Chỉ số nghẽn theo quận và top 15 trạm nghẽn.
4. Giám sát pipeline: hàng chỉ số tổng quan, độ trễ, Kafka lag.
5. Trạng thái hệ thống và một tin nhắn cảnh báo Telegram thật.
6. Bảng kết quả đo trong `docs/serving_benchmark.md`.
