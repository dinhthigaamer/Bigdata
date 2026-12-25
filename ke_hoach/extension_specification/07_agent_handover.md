# 07 — Hướng dẫn bàn giao cho Coding Agent

Tài liệu này dành cho agent triển khai kế tiếp (không có ngữ cảnh hội thoại lập kế hoạch). Hãy tuân thủ **từng bước** và không tự thiết kế lại kiến trúc.

---

## 1. Thứ tự đọc bắt buộc

1. [00_overview.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/00_overview.md) — Nắm bối cảnh và phạm vi.
2. [01_requirement_analysis.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/01_requirement_analysis.md) — Đọc kỹ bảng mâu thuẫn C1–C16.
3. [03_technical_specification.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/03_technical_specification.md) — Hợp đồng interface, schema, pseudocode.
4. [04_implementation_plan.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/04_implementation_plan.md) — Xác định task tiếp theo theo đúng thứ tự phụ thuộc.
5. File `tasks/task_XX.md` của task bạn đang làm.
6. Khi cần kiểm thử: [05_testing_specification.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/05_testing_specification.md).
7. Khi gặp thắc mắc/edge case: [06_decisions_and_assumptions.md](file:///home/pthi35/code/Hust/2026_1/Pig%20Data/btl_bigdata/ke_hoach/extension_specification/06_decisions_and_assumptions.md).

---

## 2. Quy ước codebase bắt buộc tuân thủ

1. **Python environment**: luôn chạy bằng `./venv/bin/python` (trừ khi bên trong Docker container).
2. **Thư viện H3**: dùng **`h3>=4.1,<5`** (API v4: `h3.latlng_to_cell(lat, lon, 8)` và `h3.cell_to_latlng(cell)`). **KHÔNG** dùng API v3 (`geo_to_h3` / `h3_to_geo`).
3. **ClickHouse SQL**: `apply_ddl` trong `serving/libs/ch_writer/ch_writer.py` tách câu lệnh bằng dấu `;`. **KHÔNG BAO GIỜ viết dấu `;` trong dòng comment `-- ...` của bất kỳ file `.sql` nào!** (Unit test `test_ddl_table_names_match_writers` sẽ fail nếu vi phạm.)
4. **Grafana Dashboards**: Mọi bảng `bigdata.<name>` được tham chiếu trong `serving/grafana/dashboards/*.json` **phải tồn tại** trong `serving/clickhouse/init/*.sql` (test `test_dashboards_reference_existing_tables` kiểm tra tự động).
5. **Tương thích ngược**:
   - Mọi field mới trên Pydantic model (`common/schemas/*.py`) phải có giá trị default.
   - Mọi cột mới trên ClickHouse phải có `DEFAULT` hoặc `Nullable`.
   - `serving/boostrap/district.py:resolve_district` phải giữ `system_id=None` là tham số tùy chọn cuối cùng.
   - Không sửa/xóa `ml/`, `gbfs_simulator/`, `docs/`, hoặc file gốc trong `ke_hoach/` (chỉ cập nhật checklist trong `04_implementation_plan.md` nếu được yêu cầu).
6. **Ghi chú chính tả thư mục sẵn có**: thư mục bootstrap trong `serving/` tên là **`serving/boostrap/`** (thiếu chữ `t`). Giữ nguyên tên này, không đổi tên thư mục!
7. **Atomic state & Parquet writes**: tái sử dụng `write_parquet_partition_atomic()` trong `batch/storage.py` và pattern `.tmp` + `.bak` + `os.replace()` trong `speed/lib/processor.py`.
8. **Tên `bird-new-york`**: không poll mặc định, nhưng không xóa lịch sử file trong `data/raw/`, `out/`, `static_data/`.

---

## 3. Các ràng buộc triển khai

- **Không** tự ý đổi `TRUCK_DELTA_THRESHOLD` (`8` trong `batch/config.py`) hoặc `rebalance_threshold` (`15` trong `speed/config.yaml`) khi chưa được user xác nhận.
- **Không** thêm Spark Streaming job JVM thứ 2 để gom H3; dùng Python thuần (`speed/jobs/virtual_station_aggregator.py`).
- **Không** dùng `num_docks_available = 0` cho trạm ảo; luôn là `None` (Python) / `NULL` (ClickHouse).
- **Không** gửi cảnh báo Telegram cho `veo-nyc`, `veo-nyq`, hoặc `lime_new_york`; chỉ gửi cho `lyft_nyc`.
- **Không** chạy hoặc sửa `ml/` trong đợt mở rộng này.
- **Không** commit secret (`.env`, `TELEGRAM_BOT_TOKEN`).

---

## 4. Quy trình thực thi 1 task

Với mỗi `tasks/task_XX.md`:
1. Đọc toàn bộ task file và mở đúng các file được liệt kê ở mục **Files to Modify**.
2. Kiểm tra điều kiện **Prerequisites** đã đạt.
3. Thực hiện tuần tự các bước trong **Implementation Steps**.
4. Viết / cập nhật test theo mục **Testing Requirements**.
5. Chạy test liên quan + regression tests cơ bản:
   ```bash
   ./venv/bin/python -m pytest ingestion/tests/ serving/tests/ speed/tests/ -q
   ./venv/bin/python -m unittest batch/tests/test_batch_pipeline.py batch/tests/test_silver_to_gold.py batch/tests/test_bat_t6.py batch/tests/test_bat_t7.py -v
   ```
6. Kiểm tra từng mục trong **Acceptance Criteria** và **Completion Checklist**.
7. Chuyển sang task tiếp theo theo `04_implementation_plan.md`.

---

## 5. Xử lý khi bị chặn (Blocked)

- Nếu thiếu package `h3`: chạy `./venv/bin/pip install "h3>=4.1,<5"` (nếu môi trường có mạng); nếu không có mạng thì báo rõ cho người dùng và dừng task cần `h3` thay vì tự viết giả thuật toán H3.
- Nếu gặp một câu hỏi thuộc mục **Unresolved Questions** (`Q1`–`Q7` trong `06_decisions_and_assumptions.md`): áp dụng phương án tạm đã ghi trong bảng đó và ghi chú rõ trong kết quả bàn giao.
- Nếu cần chạy Docker (`kafka`, `clickhouse`, `grafana`, `seaweedfs`) mà daemon Docker không sẵn sàng: hoàn thành toàn bộ code + unit test offline, liệt kê rõ các lệnh integration test cần người dùng chạy khi Docker bật.

---

## 6. Định nghĩa hoàn thành (Definition of Done)

Đợt mở rộng chỉ được coi là **Hoàn thành** khi:
- [ ] Cả 12 task (`EXT-01` → `EXT-12`) đạt toàn bộ Acceptance Criteria.
- [ ] Tất cả unit test mới và cũ đều pass (0 failed).
- [ ] Migration ClickHouse `001_multimodal_extension.sql` chạy sạch và `init/*.sql` khớp cấu trúc.
- [ ] Citi Bike (`lyft_nyc`), Veo Bronx (`veo-nyc`), Veo Queens (`veo-nyq`) chạy liên tục ≥ 24 giờ.
- [ ] Bronze có dữ liệu `vehicle_status`.
- [ ] Grafana hiển thị bản đồ micromobility chung (lọc hãng/vùng/loại xe), bản đồ pin yếu, panel so sánh Veo Bronx vs Queens (và Lime vs Veo nếu bật `ENABLE_LIME=true`).
- [ ] Query Fusion khớp kiểm tra tay cho 1 trạm thật và 1 trạm ảo.
- [ ] Telegram chỉ gửi cảnh báo cho `lyft_nyc`.
