# 01 — Phân tích yêu cầu và đối chiếu mâu thuẫn

Quy ước ký hiệu trong tài liệu:
- **[DOC]**: Yêu cầu ghi trực tiếp trong tài liệu `ke_hoach/`.
- **[REC]**: Đề xuất kỹ thuật của kiến trúc sư để lấp khoảng trống triển khai một cách nhất quán với codebase hiện tại.
- **[CODE]**: Hành vi đã xác minh từ mã nguồn thực tế trong repository.

---

## 1. Yêu cầu chức năng (Functional Requirements)

| ID | Nguồn | Mô tả yêu cầu | Ánh xạ task |
| :--- | :--- | :--- | :--- |
| FR-01 | [DOC] | Thu thập dữ liệu **Citi Bike** (`lyft_nyc` — `station_status`, `station_information`), **Veo Bronx** (`veo-nyc` — `free_bike_status`), **Veo Queens** (`veo-nyq` — `free_bike_status`); hỗ trợ bật/tắt **Lime NYC** (`lime_new_york` — `free_bike_status`). | `EXT-02` |
| FR-02 | [DOC] | **Loại bỏ** `bird-new-york` khỏi danh sách nguồn poll mặc định (lý do: còn 1 xe, mốc dừng 4/12, `station_status` rỗng). | `EXT-02` |
| FR-03 | [DOC] | Poller lấy URL từng feed từ `gbfs.json` và gọi theo chu kỳ **`max(ttl, 60)` giây** (Veo báo `ttl = 0`, không được poll mỗi 5 giây). | `EXT-02` |
| FR-04 | [DOC] | Chuẩn hóa bản ghi xe tự do với các trường: `system_id`, `operator`, `vehicle_id`, `vehicle_type`, `lat`, `lon`, `is_disabled`, `is_reserved`, `current_range_meters`, `feed_last_updated`, `ingest_timestamp`. **Loại bỏ `rental_uris`** (chứa số xe cố định). Tra cứu feed `vehicle_types` để phân biệt `scooter` với `e-bike`/`bicycle`. | `EXT-01`, `EXT-02` |
| FR-05 | [DOC] | Giám sát và xử lý lỗi từng nguồn (HTTP 429, đổi schema GBFS, lỗi mạng); theo dõi số bản ghi, độ phủ và độ trễ từng `system_id`. | `EXT-03` |
| FR-06 | [DOC] | Gom xe tự do thành **trạm ảo** bằng lưới **H3 độ phân giải 8** (~0,7 km²). `station_id = <system_id>:<h3_cell>` để hai hãng cùng ô không ghi đè nhau; giữ riêng cột `h3_cell` để ghép so sánh. | `EXT-01`, `EXT-06` |
| FR-07 | [DOC] | Quy tắc lọc xe khả dụng khi tạo trạm ảo: `is_disabled == False` AND `is_reserved == False` AND (`current_range_meters is None` OR `current_range_meters > 0`). | `EXT-06` |
| FR-08 | [DOC] | Loại bỏ xe nằm trong bán kính **100 m** quanh tọa độ `(40.9056, -73.8346)` (nghi là kho hoặc điểm sửa chữa; đã xác minh có **38 xe** Veo Bronx trong dữ liệu mẫu nằm trong bán kính này). | `EXT-06` |
| FR-09 | [DOC] | Gán `last_reported = last_updated` của feed (`feed_last_updated`). Đặt **`num_docks_available = NULL`** (không đặt `0`) để không kích hoạt cảnh báo `FULL`. | `EXT-01`, `EXT-06`, `EXT-07` |
| FR-10 | [DOC] | **Xử lý ô 0 xe và chống false-zero**: Ô H3 từng có xe của `system_id` đó mà chu kỳ hiện tại không còn xe khả dụng thì phát bản ghi `num_bikes_available = 0`. Nếu lần gọi/snapshot bị lỗi hoặc số xe trả về ít bất thường thì **bỏ qua cả chu kỳ**, không phát hàng loạt số 0. | `EXT-06` |
| FR-11 | [DOC] | **Gán vùng (`district`)**: Veo theo `system_id` (`veo-nyc` → `Bronx`, `veo-nyq` → `Queens`); Lime tạm chia theo vĩ độ `lat >= 40.79` → `Bronx`, ngược lại → `Queens` (xem cảnh báo mâu thuẫn ở Mục 5). | `EXT-05` |
| FR-12 | [DOC] | **Pin yếu**: Ngưỡng đề xuất `current_range_meters < 5000` (5 km). Mỗi ô trạm ảo tính thêm `low_battery_count` (số xe khả dụng có `0 < current_range_meters < 5000`) và `low_battery_ratio`. *(Xác minh trên dữ liệu mẫu: Veo Bronx 12 xe, Veo Queens 13 xe, Lime 568 xe).* | `EXT-01`, `EXT-06`, `EXT-07`, `EXT-08` |
| FR-13 | [DOC] | **Cảnh báo & Telegram**: Telegram **tạm chỉ gửi cho Citi Bike (`lyft_nyc`)**. Trạm ảo chỉ ghi `alerts_log` khi ô thường có từ **10 xe trở lên** (baseline ≥ 10). | `EXT-07`, `EXT-10` |
| FR-14 | [DOC] | **Job C (Bronze)**: Lưu dữ liệu từ topic `vehicle.status` vào tầng Bronze Parquet (cùng cấu trúc phân vùng `year=/month=/day=/hour=`). | `EXT-04` |
| FR-15 | [DOC] | **Batch Gold & Batch View**: Làm sạch Silver hỗ trợ `vehicle_status` và `num_docks_available = NULL`; tạo `station_hourly` bao gồm trạm ảo (bỏ bắt buộc `station_profile_24h` và `forecast_features` trong đợt này); nạp `station_flow_batch` và `batch_watermark` vào ClickHouse. | `EXT-08`, `EXT-09` |
| FR-16 | [DOC] | **Query Fusion**: `bigdata.v_station_flow_hourly` ghép Batch View và Real-time View theo mốc T của từng hệ thống, trả đủ cột mở rộng (`operator`, `h3_cell`, `district`, `is_virtual`, `low_battery_count`, `low_battery_ratio`), khớp kiểm tra tay cho 1 trạm thật và 1 trạm ảo. | `EXT-10` |
| FR-17 | [DOC] | **Grafana — Bản đồ micromobility chung** (Bắt buộc): hiển thị cả trạm Citi Bike và trạm ảo, lọc theo hãng (`operator`/`system_id`), vùng (`district`), loại xe (`vehicle_type`). | `EXT-11` |
| FR-18 | [DOC] | **Grafana — So sánh theo vùng** (Bắt buộc): Veo Bronx (`veo-nyc`) vs Veo Queens (`veo-nyq`) về số xe, mức biến động theo giờ, số ô trống. | `EXT-12` |
| FR-19 | [DOC] | **Grafana — Bản đồ pin yếu** (Nên làm): hiển thị các ô H3 cần thay pin trước theo `low_battery_count` / `low_battery_ratio`. | `EXT-11` |
| FR-20 | [DOC] | **Grafana — So sánh hãng** (Khi Lime chạy được): so sánh Lime vs Veo trong cùng `h3_cell`: tỷ trọng xe, số ô cả hai cùng hết xe. | `EXT-12` |
| FR-21 | [DOC] | **Grafana — Nhịp theo giờ và thời tiết** (Chỉ demo): Citi Bike vs xe không trạm, đã chuẩn hóa theo quy mô đội xe. | `EXT-12` (tùy chọn/demo) |

---

## 2. Yêu cầu dữ liệu (Data Requirements)

### 2.1 Nguồn dữ liệu và định dạng đầu vào

Đã kiểm tra trực tiếp trên `ingestion/const.py`, `data/raw/`, `out/`, `static_data/`:

| `system_id` | `operator` [REC] | URL `gbfs.json` | Feed sử dụng | Version | TTL thực tế | Tình trạng dữ liệu mẫu | Quyết định |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `lyft_nyc` | `citibike` | `https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json` | `station_status`, `station_information` | `2.3` | `60` | 2.519 trạm status; 2.521 trạm info (`static_data/`); có `vehicle_types_available` | **Bắt buộc** |
| `veo-nyc` | `veo` | `https://cluster-prod.veoride.com/api/shares/name/nyc/gbfs` | `free_bike_status`, `vehicle_types` (nếu có) | `2.2` | `0` | 1.342–1.357 xe; **100% thiếu `last_reported`**; **100% có `rental_uris`**; `vehicle_type_id` ∈ `{'1','3','4'}`; 38 xe trong bán kính 100 m quanh `(40.9056, -73.8346)` | **Bắt buộc** |
| `veo-nyq` | `veo` | `https://cluster-prod.veoride.com/api/shares/name/nyq/gbfs` | `free_bike_status`, `vehicle_types` (nếu có) | `2.2` | `0` | 1.354–1.376 xe; **100% thiếu `last_reported`**; **100% có `rental_uris`**; `vehicle_type_id` ∈ `{'1','3'}`; 0 xe quanh depot | **Bắt buộc** |
| `lime_new_york` | `lime` | `https://data.lime.bike/api/partners/v2/gbfs/new_york/gbfs.json` | `free_bike_status`, `vehicle_types` (nếu có) | `2.2` | `60` | 4.265 xe trong `out/raw.http_response.lime_new_york.jsonl`; có `last_reported`, `vehicle_type="scooter"`, `vehicle_type_id="2"`, 568 xe < 5 km; 0 có `rental_uris` | **Tùy chọn** (bật bằng env/config) |
| `bird-new-york` | `bird` | `https://mds.bird.co/gbfs/v2/public/new-york/gbfs.json` | Không dùng | `2.3` | `60` | 1 xe, mốc dừng 4/12, `station_status` rỗng | **Loại** |

> **Phát hiện quan trọng từ dữ liệu mẫu:**
> 1. `veo-nyc` và `veo-nyq` không trả trường `last_reported` trên từng xe (1.357/1.357 và 1.354/1.354 là `null`), do đó quy tắc FR-09 (`last_reported = last_updated` của feed) là **bắt buộc**.
> 2. `veo-nyc` và `veo-nyq` trả `ttl = 0`, vì vậy nếu không nâng `MIN_INTERVAL` từ `5` lên `60` (FR-03), poller sẽ gọi Veo mỗi 5 giây (nguy cơ bị chặn / tốn băng thông).
> 3. `out/raw.http_response.veo-*.jsonl` hiện chưa có bản lưu `vehicle_types`, nên ánh xạ `vehicle_type_id` → `vehicle_type` phải ưu tiên tra `vehicle_types` từ `gbfs.json` khi runtime, có fallback an toàn (`bike.get("vehicle_type")` của Lime, hoặc `"unknown"` nếu feed không khai báo `vehicle_types`).
> 4. `common/schemas/free_bike_status.py` hiện **đưa `rental_uris` vào `extra`**, vi phạm quy tắc bỏ `rental_uris` vì chứa số xe cố định.

### 2.2 Schema chuyển đổi & Đích lưu trữ

- **Kafka Topics** (giữ nguyên tên topic đã tạo bởi `ingestion/create_topics.sh`):
  - `vehicle.status` (6 partitions, retention 7 ngày): key = `<system_id>:<vehicle_id>`, envelope `FreeBikeStatusEnvelope`.
  - `station.status` (6 partitions, retention 7 ngày): key = `<system_id>:<station_id>` (với trạm ảo: `<system_id>:<h3_cell>`), envelope `StationStatusEnvelope`.
  - `station.info` (3 partitions, compact): key = `<system_id>:<station_id>`, envelope `StationInfoEnvelope`.
  - `raw.http_response` (3 partitions, retention 7 ngày): nguyên bản HTTP response (chỉ giữ để replay; *lưu ý xem FR-04 về `rental_uris`*).
  - `ingestion.dlq` (1 partition, retention 30 ngày): lỗi chuẩn hóa.
- **S3A / Local Data Lake (Parquet nén Snappy)**:
  - `bronze/vehicle_status/year=YYYY/month=MM/day=DD/hour=HH/part-*.parquet` (MỚI)
  - `bronze/station_status/...` (chứa cả trạm thật và trạm ảo)
  - `bronze/station_information/...` (chứa cả metadata trạm thật và tâm ô H3 trạm ảo)
  - `silver/vehicle_status/date=YYYY-MM-DD/data.parquet` (MỚI)
  - `silver/station_status/date=YYYY-MM-DD/data.parquet` (cập nhật hỗ trợ `num_docks_available` nullable và các cột mở rộng)
  - `silver/quarantine/<dataset>/date=YYYY-MM-DD/quarantine.parquet`
  - `gold/station_hourly/date=YYYY-MM-DD/data.parquet` (cập nhật thêm cột mở rộng)
- **ClickHouse (`bigdata.*`)**:
  - `dim_station`, `station_district`, `v_dim_station`
  - `station_latest`, `station_status_rt`, `station_flow_rt`, `alerts_log`
  - `station_flow_batch`, `batch_watermark`, `v_batch_watermark`
  - `v_station_flow_hourly`

### 2.3 Vòng đời dữ liệu & Retention

- Kafka: **giữ nguyên** `ingestion/create_topics.sh` (7 ngày cho `station.status`, `vehicle.status`, `weather`, `raw.http_response`; compact cho `station.info`; 30 ngày cho `ingestion.dlq` / `dlq`).
- ClickHouse [CODE]: `station_status_rt` TTL 30 ngày; `station_flow_rt` TTL 30 ngày; `alerts_log` TTL 90 ngày; `pipeline_metrics` TTL 30 ngày; `station_flow_hourly_rt` TTL 90 ngày. *(Ghi chú mâu thuẫn: `speed/config.yaml` ghi `station_status_rt_ttl_hours: 48` nhưng DDL thực tế là `30 DAY` — giữ nguyên TTL 30 ngày trong đợt mở rộng để không mất dữ liệu kiểm chứng).*
- Bronze/Silver/Gold Parquet: không tự động xóa trong đợt này; [DOC] dữ liệu đợt mở rộng dự kiến tích lũy khoảng ~3 ngày (22–25/12) cho báo cáo.

---

## 3. Yêu cầu hệ thống (System Requirements)

### 3.1 Module / Service mới cần tạo
1. **`common/virtual_station.py`** [REC]: hằng số và hàm thuần dùng chung (mapping `operator`, depot `(40.9056, -73.8346)` bán kính 100 m, ngưỡng pin yếu `5000 m`, H3 resolution `8`, `haversine_m`, `resolve_virtual_station_district`, `is_vehicle_available`).
2. **`speed/lib/virtual_station.py`** [REC]: lõi gom ô H3, theo dõi state ô đã từng có xe (`prev_active_cells`), phát hiện snapshot lỗi/giảm đột biến (anomaly guard), tính `low_battery_count` / `low_battery_ratio`, tạo `StationStatusEnvelope` & `StationInfoEnvelope`.
3. **`speed/jobs/virtual_station_aggregator.py`** [REC]: tiến trình Python nhẹ (dùng `confluent-kafka` Producer/Consumer) đọc `vehicle.status`, gom theo từng chu kỳ snapshot của mỗi `system_id`, phát trạm ảo vào `station.status` và metadata tâm ô H3 vào `station.info`. Chạy như container riêng `virtual-station-aggregator` trong Docker Compose (khi triển khai).

### 3.2 Service hiện có cần sửa đổi
- `common/`: `envelope.py`, `schemas/free_bike_status.py`, `schemas/station_status.py`, `schemas/station_info.py`.
- `ingestion/`: `const.py`, `polling.py`, `monitoring.py`, `replay.py` (chỉ nếu cần).
- `batch/`: `config.py`, `kafka_to_bronze.py`, `bronze_to_silver.py`, `silver_to_gold.py`, `gold_to_clickhouse.py`, `dags/daily_batch_dag.py`.
- `speed/`: `config.yaml`, `lib/models.py`, `lib/transforms.py`, `lib/processor.py`, `lib/rules.py`, `lib/clickhouse_sink.py`.
- `serving/`: `clickhouse/init/010_realtime.sql`, `020_batch.sql`, `040_serving.sql`, `boostrap/district.py`, `boostrap/load_dim_station.py`, `grafana/provisioning/alerting/rules.yaml`, `grafana/dashboards/`.
- Hạ tầng (ghi rõ trong spec, **không sửa trong task lập kế hoạch này**): `requirements.txt`, `speed/Dockerfile`, `serving/Dockerfile`, `batch/requirements.txt`, `docker-compose.yml`.

### 3.3 Không cần sửa
- `ml/` và `batch/dags/nightly_ml_retrain_dag.py` (giữ nguyên, nằm ngoài phạm vi).
- `gbfs_simulator/` (không dùng cho pipeline đa nguồn thực tế; xem Mục 5 về khác biệt schema).
- `ingestion/create_topics.sh` (đã có sẵn `vehicle.status` 6 partitions).

---

## 4. Yêu cầu phi chức năng (Non-functional Requirements)

| Hạng mục | Nguồn | Yêu cầu / Khuyến nghị |
| :--- | :--- | :--- |
| **Độ tin cậy / Liên tục** | [DOC] | Citi Bike và hai hệ thống Veo phải chạy liên tục ít nhất **24 giờ** (`restart: unless-stopped` / tự khởi động lại, kiểm tra số bản ghi mỗi sáng). |
| **Chịu lỗi (Fault Tolerance)** | [DOC]/[REC] | Khi một feed lỗi hoặc trả về số xe ít bất thường, H3 Aggregator **không phát hàng loạt bản ghi 0**; checkpoint state ô đã hoạt động xuống file JSON atomic (giống mẫu `station_state.json` của Job A) để restart không mất lịch sử ô 0 xe. |
| **Tương thích ngược (Backward Compatibility)** | [REC] | Mọi trường mới trên `StationStatus`, `StationInfo`, ClickHouse DDL, `station_hourly` đều phải có **giá trị mặc định hoặc `Nullable`**, để dữ liệu cũ của `lyft_nyc` và các unit test hiện hữu tiếp tục pass. |
| **Hiệu năng / Tải** | [DOC] | Đợt này giảm kiểm thử tải (`ING-T7`) còn 3 mức: **`100`**, **`1.000`**, **`5.000 msg/s`**. `SPD-T7` **chỉ đo độ trễ đầu cuối** (không đặt mục tiêu tinh chỉnh mới; mục tiêu lịch sử trong `Công việc.csv` là `< 3s` độ trễ Speed và `< 100 ms` truy vấn OLAP). |
| **Tiêu thụ tài nguyên** | [REC] | H3 Aggregator viết bằng **Python thuần + `confluent-kafka` + `h3`** (không thêm Spark job JVM thứ hai) để tiết kiệm RAM/CPU trên môi trường Docker dev. |
| **Tính bảo mật / Riêng tư** | [DOC] | Loại bỏ `rental_uris` khỏi bản ghi chuẩn hóa `vehicle.status` vì chứa số xe cố định. *(Lưu ý: `raw.http_response` vẫn giữ nguyên HTTP body nếu bật `--raw`; xem mục rủi ro ở `06_decisions_and_assumptions.md`).* |
| **Khả năng bảo trì** | [REC] | Tái sử dụng tối đa pattern có sẵn: `EnvelopeBase`, `StatefulStationProcessor` atomic JSON state, `ClickHouseWriter`, `write_parquet_partition_atomic`, `pytest`/`unittest`. |

---

## 5. Phát hiện mâu thuẫn & sai lệch giữa Tài liệu và Codebase

Mỗi mâu thuẫn dưới đây được phát hiện trực tiếp khi đối chiếu `ke_hoach/` và `docs/` với mã nguồn thực tế:

| # | Hạng mục | Tài liệu nói gì | Codebase thực tế | Quyết định xử lý |
| :--- | :--- | :--- | :--- | :--- |
| C1 | Trạng thái các task lõi `BAT-T5`, `BAT-T6`, `SRV-T6` | `Công việc.csv` ghi `BAT-T5` = Đang làm (0%), `BAT-T6`/`SRV-T6` = Chưa bắt đầu; PDF yêu cầu làm `BAT-T5`, `BAT-T6`, `SRV-T6`. | `batch/silver_to_gold.py`, `batch/forecast_features.py`, `batch/gold_to_clickhouse.py`, `serving/clickhouse/init/040_serving.sql`, `serving/grafana/dashboards/batch_fusion.json` **đã tồn tại và unit test pass**. | Coi code hiện có là nền tảng và **mở rộng** thêm cột trạm ảo / pin yếu thay vì viết lại từ đầu. |
| C2 | ML Module | PDF mục 1 & 8 và `ML Module.csv` đều ghi "Hoãn / để sau". | Thư mục `ml/` đầy đủ, `batch/dags/nightly_ml_retrain_dag.py` và service `ml-inference` trong `docker-compose.yml` **đã tồn tại**. | Không xóa, không sửa `ml/`; giữ nguyên và loại khỏi phạm vi kiểm thử/mở rộng đợt này. |
| C3 | Tên trường `bike_id` vs `vehicle_id` | PDF mục 4 ghi trường chuẩn hóa là `vehicle_id`. | `common/schemas/free_bike_status.py` dùng `bike_id`; `gbfs_simulator/schemas/vehicle_status.v1.json` dùng `vehicle_id`. | Trong `FreeBikeStatus`, giữ `bike_id`? **KHÔNG** — thêm chuẩn hóa alias để tương thích: giữ `vehicle_id` làm trường canonical mới (chấp nhận cả `bike_id` từ GBFS 2.x và `vehicle_id` từ GBFS 3.0) hoặc `@model_validator` đồng bộ `bike_id` ↔ `vehicle_id` để không phá code cũ. Chi tiết chốt ở `03_technical_specification.md` & `06_decisions_and_assumptions.md`. |
| C4 | Lỗi `FreeBikeStatusEnvelope` trong `common/envelope.py` | `ingestion/INGESTION_REPORT.md` khẳng định `FreeBikeStatusEnvelope` hoạt động cùng chuẩn schema. | `FreeBikeStatusEnvelope` **kế thừa `GbfsEnvelope.key()` trả `f"{system_id}:{payload.station_id}"`** (luôn là `:None` với xe tự do!) VÀ **thiếu khỏi union `AnyEnvelope`** (gây `ValidationError` khi gọi `parse_envelope()`). | **Phải sửa ngay** trong `EXT-01`. |
| C5 | `batch/kafka_to_bronze.py` bỏ qua `vehicle.status` | PDF `BAT-E1` yêu cầu Job C nhận `vehicle.status`. | `kafka_to_bronze.py:41,67` **chủ động bỏ qua** `vehicle.status.` và `record_type == "free_bike_status"`. Test `batch/tests/test_batch_pipeline.py:258` còn assert hành vi skip này. | **Phải sửa cả code và test** trong `EXT-04`. |
| C6 | `num_docks_available` kiểu non-null | PDF mục 4 bắt buộc đặt `num_docks_available = NULL` cho trạm ảo để không kích hoạt cảnh báo `FULL`. | `common/schemas/station_status.py`, `batch/storage.py:parse_silver_row_fast`, `speed/lib/processor.py`, `speed/lib/clickhouse_sink.py`, `serving/clickhouse/init/010_realtime.sql` đều ép `num_docks_available` thành `int` mặc định `0` (`UInt16 DEFAULT 0`, không `Nullable`). | **Phải chuyển sang `Optional[int]` / `Nullable(UInt16)`** ở toàn tuyến (`EXT-01`, `EXT-05`, `EXT-07`, `EXT-08`). |
| C7 | Ngưỡng lọc xe tải điều phối (`rebalance_threshold`) | `Công việc.csv` ghi `|Δ| > 15`; `batch/README.md` ghi `TRUCK_DELTA_THRESHOLD=8`. | `batch/config.py:69` = **`8`**; `speed/config.yaml:7` = **`15`**. | Không tự ý đổi ngưỡng lõi trong đợt này; ghi nhận là rủi ro lệch số liệu Batch vs Speed khi kiểm tra tay Query Fusion (xem `06_decisions_and_assumptions.md`). |
| C8 | Ranh giới vĩ độ Bronx/Queens của Lime | PDF mục 4 ghi: *"Lime tạm chia theo vĩ độ **40,79** (trên là Bronx, dưới là Queens)"*. | `serving/boostrap/district.py:34` dùng `BRONX_SOUTH_LAT = 40.798` và phân loại đầy đủ 5 borough + New Jersey (đã đạt ≥ 99% chính xác trên `static_data/station.info.lime_new_york.jsonl`!). | Theo đúng PDF cho trạm ảo Lime (`lat >= 40.79` → `Bronx`, ngược lại `Queens`) trong quy tắc chuyên biệt của trạm ảo **hoặc** giữ `district.py` cho trạm thật (`lyft_nyc`). Chi tiết chốt tại `06_decisions_and_assumptions.md` (ADR-005). |
| C9 | `ingestion/polling.py` chu kỳ `MIN_INTERVAL` | PDF mục 4 yêu cầu `max(ttl, 60)` giây. | `ingestion/polling.py:85` đặt `MIN_INTERVAL = 5`; Veo trả `ttl = 0` nên đang poll mỗi 5 giây! | **Phải sửa** thành `MIN_GBFS_POLL_INTERVAL = 60` cho feed GBFS (giữ `MIN_INTERVAL = 5` làm trần dưới backoff khi lỗi nếu cần) trong `EXT-02`. |
| C10 | Schema `vehicle.status` của `gbfs_simulator` vs `common/envelope.py` | Tài liệu mô tả 1 schema thống nhất. | `gbfs_simulator/schemas/vehicle_status.v1.json` là object phẳng (`additionalProperties: false`, không envelope, có `source`/`ingested_at`), khác hoàn toàn `FreeBikeStatusEnvelope`. | Không động vào `gbfs_simulator` trong đợt này; H3 Aggregator và Job C bám chuẩn **`FreeBikeStatusEnvelope`** của `common/envelope.py`. |
| C11 | `station_status_rt` TTL | `speed/config.yaml:22` ghi `station_status_rt_ttl_hours: 48`. | `serving/clickhouse/init/010_realtime.sql:65` đặt `TTL ... + INTERVAL 30 DAY DELETE`. | Giữ nguyên `30 DAY` trong ClickHouse (tránh mất dữ liệu khi chạy thử/báo cáo 3 ngày). |
| C12 | `docs/ingestion_workflow.md` & `docs/system_architecture.md` lỗi thời | `ingestion_workflow.md` nói `common/schemas/free_bike_status.py` rỗng; `system_architecture.md` nói root `docker-compose.yml` dùng `minio:9000`. | `free_bike_status.py` đã có 130 dòng; root `docker-compose.yml` đã dùng `seaweedfs:8333` (chỉ thiếu `seaweedfs-init`). | Dùng code hiện tại làm chuẩn; không sửa file trong `docs/`. |
| C13 | `batch/bronze_to_silver.py` & `data_quality.py` và `raw_envelope` | — | `batch/bronze_to_silver.py:parse_silver_row_fast` yêu cầu `last_reported != None` cho `station_status` và chưa có nhánh `vehicle_status`. | Cập nhật trong `EXT-08` để `vehicle_status` được làm sạch và `station_status` chấp nhận `num_docks_available = None`. |
| C14 | Thiếu thư viện `h3` | PDF yêu cầu ô H3 độ phân giải 8. | `h3` **chưa được cài** trong `./venv`, `requirements.txt`, `speed/Dockerfile`, `serving/Dockerfile`, `batch/requirements.txt`. | Thêm `h3>=4.1,<5` (chốt API v4: `h3.latlng_to_cell` / `h3.cell_to_latlng`) vào `requirements.txt` và `speed/Dockerfile` trong `EXT-01` / `EXT-06`. |
| C15 | `serving/grafana/provisioning/alerting/rules.yaml` gửi Telegram cho tất cả hệ thống | PDF mục 4 ghi: *"Telegram tạm chỉ gửi cho Citi Bike."* | Rule A (`alerts_log_1m`) và Rule C (`alerts_log_5m`) **không lọc `system_id = 'lyft_nyc'`**. | Cập nhật SQL Rule A và Rule C thêm `AND system_id = 'lyft_nyc'` (Rule B giữ heartbeat pipeline; Rule D/E của ML-09 giữ nguyên). |
| C16 | `batch/dags/daily_batch_dag.py` chạy `forecast_features` | PDF `BAT-T6` ghi "bỏ `forecast_features`". | DAG `gbfs_daily_batch_pipeline` gọi cứng `forecast_features` ở giữa `silver_to_gold` và `gold_to_clickhouse`. | Thêm cờ/env `BATCH_SKIP_ML_FEATURES` (mặc định `true` trong cấu hình extension hoặc tham số `--skip-forecast-features`) trong `EXT-09`. |
