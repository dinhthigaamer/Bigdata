# 00 — Tổng quan dự án và kế hoạch mở rộng đa nguồn GBFS

## 1. Bối cảnh dự án

Repository: `/home/pthi35/code/Hust/2026_1/Pig Data/btl_bigdata`

Hệ thống của **Nhóm 18** là nền tảng thu thập, xử lý và trực quan hóa dữ liệu xe đạp/phương tiện chia sẻ theo chuẩn **GBFS** (General Bikeshare Feed Specification) tại khu vực **New York City**, được xây dựng theo **Kiến trúc Lambda + Medallion**:

- **Ingestion layer** (`ingestion/`, `common/`): Thu thập dữ liệu GBFS và thời tiết Open-Meteo, bọc trong canonical envelope (`common/envelope.py`), đẩy vào Apache Kafka (KRaft 4.3.1).
- **Speed layer** (`speed/`): Spark Structured Streaming 3.5.3 ("Job A") đọc Kafka, khử trùng lặp, tính delta thuê/trả, lọc nhiễu xe tải điều phối, đánh giá 4 loại cảnh báo (`EMPTY`, `FULL`, `DISCONNECTED`, `LOW_BATTERY`), ghi trực tiếp vào ClickHouse.
- **Batch layer** (`batch/`):
  - **Job C** (`batch/kafka_to_bronze.py`): Consumer Kafka ghi dữ liệu thô (`raw_envelope`) xuống Bronze Parquet (local hoặc SeaweedFS S3A).
  - **Silver** (`batch/bronze_to_silver.py`): Chuẩn hóa UTC, kiểm tra schema, khử trùng lặp, tách bản ghi lỗi sang `quarantine/`.
  - **Gold** (`batch/silver_to_gold.py`, `batch/data_quality.py`, `batch/forecast_features.py`): Tổng hợp `station_hourly`, `station_profile_24h`, báo cáo chất lượng dữ liệu, đặc trưng ML.
  - **Publish & Orchestration** (`batch/gold_to_clickhouse.py`, `batch/dags/daily_batch_dag.py`): Đẩy Batch View (`station_flow_batch`) + mốc T (`batch_watermark`) vào ClickHouse qua Airflow 2.9.2.
- **Serving layer** (`serving/`): ClickHouse 24.8 lưu cả Real-time View, Batch View và Query Fusion (`bigdata.v_station_flow_hourly`); Grafana 11.2.0 hiển thị dashboard và gửi cảnh báo Telegram.
- **ML Module** (`ml/`, `batch/dags/nightly_ml_retrain_dag.py`, service `ml-inference` trong `docker-compose.yml`): **Đã tồn tại trong mã nguồn** nhưng nằm **ngoài phạm vi đợt mở rộng này** theo tài liệu kế hoạch `22–25/12/2026`.

## 2. Nguồn tài liệu đã phân tích

| Tài liệu trong `ke_hoach/` | Nội dung chính |
| :--- | :--- |
| `Nhóm 18 Kế hoạch mở rộng đa nguồn GBFS (22–25 12).pdf` (6 trang) | Tài liệu chính mô tả đợt mở rộng đa nguồn GBFS ngày 22–25/12/2026: phạm vi, nguồn dữ liệu, luồng xử lý, quy tắc trạm ảo H3, pin yếu, cảnh báo, đầu việc, cắt giảm, rủi ro, tiêu chí hoàn thành. |
| `ke_hoach_cong_viec_nhom18_theo_layer - Tổng quan.csv` | Phân công 4 layer (Thi, Thắng, Phú Thái, Trần Đức Thái), tiến độ tổng hợp. |
| `ke_hoach_cong_viec_nhom18_theo_layer - Mô tả hệ thống.csv` | Vai trò từng layer, 8 bước dữ liệu đi qua hệ thống, thuật ngữ. |
| `ke_hoach_cong_viec_nhom18_theo_layer - Sơ đồ hệ thống.csv` | Sơ đồ kiến trúc Lambda gốc và ví dụ Query Fusion. |
| `ke_hoach_cong_viec_nhom18_theo_layer - Công việc.csv` | 32 đầu việc lõi (ING/BAT/SPD/SRV T1–T8) và trạng thái cập nhật trên spreadsheet. |
| `ke_hoach_cong_viec_nhom18_theo_layer - ML Module (để sau).csv` | 10 đầu việc ML dự kiến để sau. |

> **Lưu ý quan trọng về trạng thái thực tế của codebase:**
> File `Công việc.csv` đánh dấu nhiều đầu việc lõi (như `BAT-T5`, `BAT-T6`, `SRV-T6`, `ML-*`) là chưa làm hoặc để sau, nhưng kiểm tra mã nguồn cho thấy các file triển khai tương ứng **đã tồn tại và test cơ bản pass** (`ingestion/tests/test_polling.py`, `serving/tests/test_serving_units.py`: 25 passed; `batch/tests/test_silver_to_gold.py`, `test_bat_t6.py`, `test_bat_t7.py`: 6 passed). Đặc tả này dựa trên **mã nguồn thực tế làm source of truth**, không dựa vào trạng thái cũ trong CSV.

## 3. Mục tiêu đợt mở rộng (22–25/12/2026)

Theo PDF kế hoạch ngày 22/12/2026:
> Đến hết thứ Sáu 25/12, hệ thống Lambda hiện có nhận thêm dữ liệu xe không trạm (dockless) ở New York, xử lý bằng **cùng một pipeline** với Citi Bike và hiển thị chung trên Grafana.

### Trong phạm vi (In-scope)
1. **Nguồn dữ liệu**:
   - **Citi Bike (`lyft_nyc`)**: nguồn trạm chính (`station_status`, `station_information`).
   - **Veo Bronx (`veo-nyc`)**: nguồn xe tự do (`free_bike_status`), **bắt buộc**.
   - **Veo Queens (`veo-nyq`)**: nguồn xe tự do (`free_bike_status`), **bắt buộc**.
   - **Lime NYC (`lime_new_york`)**: nguồn xe tự do (`free_bike_status`), **tùy chọn / có điều kiện** (chạy nếu feed ổn định và điều khoản cho phép; hiện dữ liệu mẫu trong `out/raw.http_response.lime_new_york.jsonl` có 4.265 xe).
   - **Loại bỏ `bird-new-york`** (còn 1 xe, mốc dừng ở 4/12, `station_status` rỗng).
2. **Gom xe tự do thành trạm ảo (Virtual Stations)** bằng lưới **H3 độ phân giải 8** (~0,7 km²), định danh `station_id = <system_id>:<h3_cell>`, phát lại vào topic `station.status` cùng schema với trạm thật.
3. **Lưu trữ dữ liệu thô xe tự do (`vehicle.status`) trong Bronze Parquet** thông qua Job C.
4. **Cập nhật Speed layer (Job A)** nhận trạm ảo: giữ `num_docks_available = NULL`, tránh cảnh báo `FULL`, giới hạn ghi `alerts_log` cho ô trạm ảo thường có ≥ 10 xe, thêm chỉ số pin yếu (tầm chạy < 5 km).
5. **Cập nhật Batch layer**: `station_hourly` và `station_flow_batch` hỗ trợ trạm ảo và trường mới (`operator`, `h3_cell`, `district`, `is_virtual`, `low_battery_count`, `low_battery_ratio`), cập nhật `batch_watermark` theo từng hệ thống.
6. **Cập nhật Serving layer**:
   - Schema ClickHouse (`nullable` cho `num_docks_available`, thêm cột mở rộng).
   - Query Fusion (`bigdata.v_station_flow_hourly`) khớp kiểm tra tay cho **1 trạm thật** và **1 trạm ảo**.
   - Cảnh báo Telegram **chỉ gửi cho Citi Bike (`lyft_nyc`)**.
   - Grafana: (a) Bản đồ micromobility chung (lọc theo hãng, vùng, loại xe), (b) So sánh vùng Veo Bronx vs Veo Queens, (c) Bản đồ pin yếu, (d) Panel so sánh hãng Lime vs Veo trong cùng ô H3 (khi Lime chạy được).

### Ngoài phạm vi (Out-of-scope) & Cắt giảm
Theo mục 1 và mục 8 của PDF:
- **Không làm** ML Module (giữ nguyên code `ml/` hiện có, không sửa, không chạy huấn luyện mới trong pipeline mở rộng).
- **Không suy luận** hành trình theo từng xe (không theo dõi `vehicle_id` qua thời gian để dựng trip).
- **Không phân tích** người dùng chuyển từ Citi Bike sang scooter (địa bàn gần như không trùng nhau).
- **Bỏ / hoãn** `station_profile_24h` và `forecast_features` khỏi luồng bắt buộc đợt này (giữ code cũ chạy bình thường để không phá test lõi).
- **Bỏ** tối ưu ClickHouse chuyên sâu (`SRV-T7`), chỉ đo vài truy vấn chính.
- **Giảm** kiểm thử tải (`ING-T7`) còn 3 mức: `100`, `1.000`, `5.000 msg/s`.
- **`SPD-T7`** chỉ đo độ trễ đầu cuối, không tinh chỉnh sâu.

## 4. Thiết kế tổng thể (tóm tắt)

```text
Citi Bike (lyft_nyc) station_status / station_information ──────────────────────────► station.status / station.info
Veo (veo-nyc, veo-nyq) + [Lime] free_bike_status ─► vehicle.status ─► H3 Aggregator ─► station.status / station.info
vehicle.status, station.status, station.info, weather ─► Job C ─► Bronze ─► Silver ─► Gold (station_hourly) ─► Batch View (ClickHouse)
station.status, station.info, weather ─► Job A (Spark Streaming) ─► Real-time View (ClickHouse)
Batch View + Real-time View ─► Query Fusion (v_station_flow_hourly) ─► Grafana (Bản đồ chung, Pin yếu, So sánh vùng/hãng)
```

## 5. Danh mục tài liệu trong `ke_hoach/extension_specification/`

| File | Vai trò |
| :--- | :--- |
| [00_overview.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/00_overview.md) | Tổng quan, bối cảnh, phạm vi, mục lục |
| [01_requirement_analysis.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/01_requirement_analysis.md) | Phân tích yêu cầu chức năng, dữ liệu, hệ thống, phi chức năng và mâu thuẫn tài liệu/code |
| [02_architecture_design.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/02_architecture_design.md) | Kiến trúc tích hợp, lựa chọn thiết kế, luồng dữ liệu, xử lý lỗi, triển khai Docker |
| [03_technical_specification.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/03_technical_specification.md) | Hợp đồng interface, schema Kafka/Pydantic/ClickHouse/Parquet, pseudocode chi tiết, cấu hình |
| [04_implementation_plan.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/04_implementation_plan.md) | Kế hoạch 12 task, sơ đồ phụ thuộc, ánh xạ mã việc PDF, bảng theo dõi tiến độ |
| [05_testing_specification.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/05_testing_specification.md) | Chiến lược kiểm thử unit/component/integration/e2e/failure/performance và lệnh chạy |
| [06_decisions_and_assumptions.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/06_decisions_and_assumptions.md) | Quyết định kỹ thuật (ADR), giả định, câu hỏi chưa giải quyết, rủi ro |
| [07_agent_handover.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/07_agent_handover.md) | Hướng dẫn bàn giao cho agent triển khai yếu hơn: thứ tự đọc, quy ước, ràng buộc, Definition of Done |
| `tasks/task_01.md` … `tasks/task_12.md` | 12 gói công việc chi tiết, độc lập, sẵn sàng thực thi |

## 6. Tiêu chí hoàn thành toàn đợt mở rộng (theo PDF mục 10)

- [ ] Citi Bike (`lyft_nyc`) và 2 hệ thống Veo (`veo-nyc`, `veo-nyq`) chạy liên tục ít nhất 24 giờ.
- [ ] Tầng Bronze có dữ liệu `vehicle_status` (`vehicle.status`).
- [ ] Bản đồ Grafana hiển thị đồng thời trạm Citi Bike và trạm ảo (lọc theo hãng, vùng, loại xe).
- [ ] Query Fusion khớp số kiểm tra tay cho **1 trạm thật** và **1 trạm ảo**.
- [ ] Báo cáo ghi rõ nguồn bị loại (`bird-new-york`) và giới hạn của dữ liệu (~3 ngày, mùa đông, dịp Giáng sinh).
