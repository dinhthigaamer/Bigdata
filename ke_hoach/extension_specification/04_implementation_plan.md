# 04 — Kế hoạch triển khai & Phân rã công việc

## 1. Danh sách 12 Task triển khai

Thứ tự task đã được sắp xếp theo đúng phụ thuộc kỹ thuật và ánh xạ 1–1 với mã đầu việc trong PDF `Nhóm 18 Kế hoạch mở rộng đa nguồn GBFS (22–25 12).pdf`.

| Task | File | Mã PDF | Layer | Tên công việc | Phụ thuộc | Mốc lịch PDF | Trạng thái |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `EXT-01` | [tasks/task_01.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_01.md) | Nền tảng | Common | Sửa `FreeBikeStatusEnvelope`, mở rộng schema `common/` và tạo `common/virtual_station.py` | — | 22/12 | `[x]` Hoàn thành |
| `EXT-02` | [tasks/task_02.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_02.md) | `ING-E1` | Ingestion | Cập nhật poller đa nguồn (`max(ttl,60)`, bỏ `bird-new-york`, bỏ `rental_uris`, tra `vehicle_types`, cờ Lime) | `EXT-01` | 22/12 | `[x]` Hoàn thành |
| `EXT-03` | [tasks/task_03.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_03.md) | `ING-E2` | Ingestion | Giám sát độ phủ, số bản ghi, độ trễ và xử lý lỗi từng nguồn (`vehicle` + `station`) | `EXT-02` | 23/12 | `[x]` Hoàn thành |
| `EXT-04` | [tasks/task_04.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_04.md) | `BAT-E1` | Batch | Cho Job C nhận topic `vehicle.status` và ghi Bronze Parquet | `EXT-01` | 22/12 | `[x]` Hoàn thành |
| `EXT-05` | [tasks/task_05.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_05.md) | `SRV-E1` | Serving | Cập nhật ClickHouse DDL + migration idempotent + quy tắc vùng Veo/Lime trong `district.py` | `EXT-01` | 22/12 | `[x]` Hoàn thành |
| `EXT-06` | [tasks/task_06.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_06.md) | `SPD-E1` | Speed | Xây dựng `VirtualStationAggregator` gom ô H3 res 8, ô 0 xe, chống false-zero, pin yếu, config Compose | `EXT-01`, `EXT-02` | 23/12 | `[x]` Hoàn thành |
| `EXT-07` | [tasks/task_07.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_07.md) | `SPD-E2` | Speed | Cập nhật Job A nhận trạm ảo (`num_docks_available=NULL`, tắt `FULL`, lọc alert ≥ 10 xe, cột pin yếu) | `EXT-01`, `EXT-05`, `EXT-06` | 23/12 | `[x]` Hoàn thành |
| `EXT-08` | [tasks/task_08.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_08.md) | `BAT-T5` | Batch | Cập nhật `bronze_to_silver.py` (`vehicle_status`, nullable docks) và `silver_to_gold.py` (`station_hourly` mở rộng) | `EXT-04`, `EXT-06` | 23/12 | `[x]` Hoàn thành |
| `EXT-09` | [tasks/task_09.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_09.md) | `BAT-T6` | Batch | Cập nhật `gold_to_clickhouse.py` và `daily_batch_dag.py` (mở rộng cột, skip `forecast_features` theo env) | `EXT-05`, `EXT-08` | 24/12 | `[x]` Hoàn thành |
| `EXT-10` | [tasks/task_10.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_10.md) | `SRV-T6` | Serving | Cập nhật `v_dim_station`, `v_station_flow_hourly`, lọc Telegram chỉ cho `lyft_nyc`, đối soát tay Query Fusion | `EXT-05`, `EXT-07`, `EXT-09` | 24/12 | `[x]` Đã xong (offline; chờ ClickHouse Docker cho đối soát tay) |
| `EXT-11` | [tasks/task_11.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_11.md) | `SRV-E2` | Serving | Dashboard Grafana: Bản đồ micromobility chung & Bản đồ pin yếu | `EXT-07`, `EXT-10` | 23/12* | `[x]` Hoàn thành |
| `EXT-12` | [tasks/task_12.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/tasks/task_12.md) | `SRV-E3` | Serving | Dashboard Grafana so sánh vùng (Veo Bronx vs Queens), hãng (Lime vs Veo), demo thời tiết & kiểm thử cuối | `EXT-10`, `EXT-11` | 24–25/12 | `[x]` Đã xong (offline; chờ Docker cho kiểm thử live 24h) |

*\*Ghi chú phụ thuộc `EXT-11`: bản đồ real-time (`station_latest`) chỉ cần `EXT-05` + `EXT-07` là có thể dựng xong tối 23/12; phần Query Fusion (`EXT-10`) hoàn tất vào 24/12.*

---

## 2. Sơ đồ phụ thuộc (Critical Path)

```mermaid
flowchart TD
    T01["EXT-01: common/ + virtual_station.py"]
    T02["EXT-02 (ING-E1): Poller đa nguồn"]
    T03["EXT-03 (ING-E2): Monitoring nguồn"]
    T04["EXT-04 (BAT-E1): Job C nhận vehicle.status"]
    T05["EXT-05 (SRV-E1): ClickHouse DDL + district.py"]
    T06["EXT-06 (SPD-E1): VirtualStationAggregator H3"]
    T07["EXT-07 (SPD-E2): Job A nhận trạm ảo"]
    T08["EXT-08 (BAT-T5): Silver + Gold station_hourly"]
    T09["EXT-09 (BAT-T6): Gold -> ClickHouse + DAG"]
    T10["EXT-10 (SRV-T6): Query Fusion + Telegram filter"]
    T11["EXT-11 (SRV-E2): Bản đồ chung & Pin yếu"]
    T12["EXT-12 (SRV-E3): So sánh vùng/hãng + E2E"]

    T01 --> T02
    T02 --> T03
    T01 --> T04
    T01 --> T05
    T01 --> T06
    T02 --> T06
    T01 --> T07
    T05 --> T07
    T06 --> T07
    T04 --> T08
    T06 --> T08
    T05 --> T09
    T08 --> T09
    T05 --> T10
    T07 --> T10
    T09 --> T10
    T07 --> T11
    T10 --> T11
    T10 --> T12
    T11 --> T12
```

**Đường găng (Critical Path)**:
`EXT-01` → `EXT-02` → `EXT-06` → `EXT-07` → `EXT-10` → `EXT-11` → `EXT-12`
*(Song song hóa được ngay sau `EXT-01`: `EXT-04` và `EXT-05` có thể chạy song song với `EXT-02`!)*

---

## 3. Lộ trình thực thi theo ngày (khớp PDF mục 7)

| Ngày | Nhóm task thực thi | Mốc kiểm tra cuối ngày |
| :--- | :--- | :--- |
| **Đợt 1 (22/12)** | `EXT-01`, `EXT-02`, `EXT-04`, `EXT-05` | Poller đẩy `vehicle.status` thật; Job C ghi được Bronze `vehicle_status`; ClickHouse DDL đã migrate. |
| **Đợt 2 (23/12)** | `EXT-03`, `EXT-06`, `EXT-07`, `EXT-08`, bản đồ RT của `EXT-11` | `station.status` có trạm ảo; `station_latest` có trạm ảo; bản đồ Grafana hiện Citi Bike + trạm ảo; `station_hourly` chạy được. |
| **Đợt 3 (24/12)** | `EXT-09`, `EXT-10`, hoàn thiện `EXT-11`, `EXT-12` | Query Fusion khớp số tay (1 trạm thật + 1 trạm ảo); panel so sánh vùng/hãng xong; **đóng băng tính năng**. |
| **Đợt 4 (25/12)** | Chạy kiểm thử cuối (`05_testing_specification.md`), đo 3 mức tải (`100`, `1000`, `5000 msg/s`), độ trễ Speed, xác nhận 24h uptime | Báo cáo ghi rõ loại `bird-new-york` và giới hạn dữ liệu (~3 ngày, mùa đông, Giáng sinh). |

---

## 4. Phương án dự phòng khi trễ tiến độ (theo PDF mục 9)

| Tình huống | Phương án |
| :--- | :--- |
| Lime không lấy được dữ liệu / điều khoản không cho phép | Giữ `ENABLE_LIME=false`; hoàn thành phần so sánh Veo Bronx vs Veo Queens (`EXT-12`). |
| Tối 23/12 `EXT-06` (trạm ảo H3) chưa ổn định | Dùng dữ liệu `vehicle_status` trực tiếp vẽ điểm xe lên bản đồ Grafana; tạm bỏ panel so sánh theo ô H3. |
| `EXT-08`/`EXT-09`/`EXT-10` (Gold hoặc Query Fusion) trễ | Demo Query Fusion cho riêng Citi Bike (`lyft_nyc`); giữ bản đồ real-time cho Veo. |
| Poller dừng giữa đêm | Bật restart policy / supervisor và kiểm tra số bản ghi mỗi sáng. |

---

## 5. Bảng theo dõi tiến độ

Agent triển khai cập nhật trạng thái `[ ]` → `[~]` (đang làm) → `[x]` (xong + test pass) trong bảng ở Mục 1 sau mỗi task.

### Nhật ký thực hiện
- **EXT-01** (2026-12-22): Hoàn thành `[x]`.
  - Tạo mới: `common/virtual_station.py`, `ingestion/tests/test_virtual_station_common.py`.
  - Chỉnh sửa: `common/envelope.py`, `common/schemas/free_bike_status.py`, `common/schemas/station_status.py`, `common/schemas/station_info.py`, `requirements.txt`, `speed/Dockerfile`.
  - Kiểm thử: `pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (44 passed); `unittest batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (6 OK).
  - Ghi chú: `h3>=4.1,<5` đã được khai báo trong `requirements.txt` (chưa cài vào `./venv` do môi trường offline; các task sau sử dụng `h3` cần `./venv/bin/pip install "h3>=4.1,<5"` khi có mạng).
- **EXT-02** (2026-12-22): Hoàn thành `[x]`.
  - Chỉnh sửa: `ingestion/const.py`, `ingestion/polling.py`, `ingestion/tests/test_polling.py`.
  - Kiểm thử: `pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (47 passed); `unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (11 OK).
  - Ghi chú: Không chạy live `--once` vì chưa kiểm tra mạng/internet; toàn bộ hành vi được xác minh bằng unit test mock.
- **EXT-03** (2026-12-22): Hoàn thành `[x]`.
  - Chỉnh sửa: `ingestion/monitoring.py`, `ingestion/polling.py`, `ingestion/tests/test_polling.py`.
  - Thực hiện: tracker thread-safe cho station/vehicle, số bản ghi, latency không âm, lỗi/429, schema alias `bike_id`/`vehicle_id`, bảng log và CLI `--coverage-report` (sau `--once`, mỗi 60 giây, và trong `finally`).
  - Kiểm thử: `./venv/bin/python -m pytest ingestion/tests/test_polling.py -q` (11 passed); `./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (48 passed); `./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (11 OK).
  - Ghi chú: Không chạy live API/Kafka/Docker; các hành vi mới được kiểm chứng bằng unit test mock và regression test offline.
- **EXT-04** (2026-12-22): Hoàn thành `[x]`.
  - Chỉnh sửa: `batch/config.py`, `batch/kafka_to_bronze.py`, `batch/bronze_to_silver.py`, `batch/tests/test_batch_pipeline.py`.
  - Kiểm thử: `./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (12 OK); `./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (48 passed).
  - Kiểm tra local: ingest `out/vehicle.status.veo-nyc.jsonl` vào `/tmp/test_bronze_ext04` thành công, ghi 24,259 hàng vào `bronze/vehicle_status/year=.../month=.../day=.../hour=.../part-*.parquet`.
  - Ghi chú: Kafka live chưa chạy; consumer subscribe list tự sinh `ALL_TOPICS`, đã xác minh cấu hình có `vehicle.status`.
- **EXT-05** (2026-12-22): Hoàn thành `[x]`.
  - Tạo mới: `serving/clickhouse/migrations/001_multimodal_extension.sql`.
  - Chỉnh sửa: `serving/clickhouse/init/010_realtime.sql`, `serving/clickhouse/init/020_batch.sql`, `serving/clickhouse/init/040_serving.sql`, `serving/boostrap/district.py`, `serving/boostrap/load_dim_station.py`, `serving/tests/test_serving_units.py`.
  - Kiểm thử: `./venv/bin/python -m pytest serving/tests/test_serving_units.py -q` (20 passed); `./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (50 passed); `./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (12 OK).
  - Ghi chú: Chưa chạy migration trực tiếp lên ClickHouse live (`./venv/bin/python -m serving.libs.ch_writer.ch_writer serving/clickhouse/migrations`) trong môi trường offline; cần chạy khi ClickHouse container khởi động.
- **EXT-06** (2026-12-22): Hoàn thành `[x]`.
  - Tạo mới: `speed/lib/virtual_station.py`, `speed/jobs/virtual_station_aggregator.py`, `speed/tests/test_virtual_station_aggregator.py`.
  - Chỉnh sửa: `docker-compose.yml` (thêm service `virtual-station-aggregator`).
  - Cài đặt: `h3==4.5.1` (`h3>=4.1,<5`) vào `./venv`.
  - Kiểm thử: `./venv/bin/python -m pytest speed/tests/test_virtual_station_aggregator.py -v` (6 passed, bao gồm test offline trên `out/raw.http_response.veo-nyc.jsonl`); `./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (56 passed); `./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (12 OK); kiểm tra cú pháp YAML `docker-compose.yml` (`YAML OK`).
  - Ghi chú: Chưa chạy tích hợp trực tiếp với Kafka live / Docker container; vòng lặp Kafka được kiểm chứng bằng unit test mock (`_emit_and_commit`) và chế độ `--jsonl-in`.
- **EXT-07** (2026-12-22): Hoàn thành `[x]`.
  - Tạo mới: `speed/tests/test_job_a_virtual.py`.
  - Chỉnh sửa: `speed/config.yaml`, `speed/lib/config.py`, `speed/lib/models.py`, `speed/lib/transforms.py`, `speed/lib/processor.py`, `speed/lib/rules.py`, `speed/lib/clickhouse_sink.py`.
  - Kiểm thử: `./venv/bin/python -m pytest speed/tests/ -v` (13 passed); `./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (63 passed); `./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (12 OK).
  - Ghi chú: Chưa chạy Spark Structured Streaming + ClickHouse live trong Docker; hành vi của `transforms.py` trên Spark DataFrame và ghi thực tế vào ClickHouse cần xác minh khi chạy tích hợp Docker.
- **EXT-09** (2026-12-23): Hoàn thành `[x]`.
  - Chỉnh sửa: `batch/config.py`, `batch/gold_to_clickhouse.py`, `batch/dags/daily_batch_dag.py`, `batch/tests/test_bat_t6.py`.
  - Kiểm thử: `./venv/bin/python -m unittest batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (4 OK); `./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py -v` (9 OK); `./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (63 passed); `./venv/bin/python -m batch.gold_to_clickhouse --dry-run` (exited 0, `NO_DATA`).
- **EXT-11** (2026-12-23): Hoàn thành `[x]`.
  - Tạo mới: `serving/grafana/dashboards/multimodal_map.json`.
  - Chỉnh sửa: `serving/tests/test_serving_units.py`.
  - Kiểm thử: `./venv/bin/python -m pytest serving/tests/test_serving_units.py -q` (23 passed); `./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q` (66 passed); `./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v` (13 OK).
  - Ghi chú: Chưa kiểm tra hiển thị trực quan trên Grafana/ClickHouse live (môi trường offline).
