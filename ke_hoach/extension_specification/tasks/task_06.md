### Task ID and Name
**EXT-06 (`SPD-E1`) — Xây dựng `VirtualStationAggregator` (gom ô H3 res 8, ô 0 xe, chống false-zero, pin yếu)**

### Objective
Tạo module gom xe tự do thành trạm ảo H3 độ phân giải 8 (`speed/lib/virtual_station.py`) và tiến trình Kafka consumer/producer nhẹ (`speed/jobs/virtual_station_aggregator.py`) đọc `vehicle.status`, lọc kho/depot và xe khả dụng, tính chỉ số pin yếu (< 5 km), phát ô 0 xe khi ô biến mất, chặn false-zero khi snapshot sụt bất thường, xuất `StationStatusEnvelope` vào `station.status` và `StationInfoEnvelope` vào `station.info`.

### Prerequisites
- `EXT-01` đã hoàn thành (`common/virtual_station.py`, `FreeBikeStatusEnvelope`, `StationStatus`).
- `EXT-02` đã hoàn thành (hoặc có file `out/raw.http_response.veo-nyc.jsonl` để test offline).
- Package `h3>=4.1,<5` đã cài trong `./venv`.

### Files to Modify
- `docker-compose.yml` *(chỉ khi chạy thực tế trên Docker — thêm service `virtual-station-aggregator`)*

### Files to Create
- `speed/lib/virtual_station.py`
- `speed/jobs/virtual_station_aggregator.py`
- `speed/tests/test_virtual_station_aggregator.py`

### Implementation Steps
1. Tạo `speed/lib/virtual_station.py`:
   - Import từ `common.virtual_station`: `H3_RESOLUTION`, `get_operator`, `is_in_depot`, `is_low_battery_range`, `is_vehicle_available`, `make_virtual_station_id`, `resolve_virtual_station_district`.
   - Import `h3` (API v4: `h3.latlng_to_cell(lat, lon, H3_RESOLUTION)` và `h3.cell_to_latlng(cell)`).
   - Dataclass `CellStats`: `available: int = 0`, `disabled: int = 0`, `ebikes: int = 0`, `low_battery: int = 0`, `vtypes: Counter = field(default_factory=Counter)`.
   - Dataclass `SystemSnapshotBuffer`: `feed_ts: datetime`, `first_received_mono: float`, `last_received_mono: float`, `vehicles: dict[str, dict] = field(default_factory=dict)`.
   - Class `VirtualStationAggregator`:
     - `__init__(self, state_path: Optional[Path] = None, min_count_ratio: float = 0.5, history_size: int = 20, h3_fn=None, center_fn=None)`:
       - Cho phép inject `h3_fn`/`center_fn` để test dễ dàng nếu cần (mặc định dùng `h3.latlng_to_cell` / `h3.cell_to_latlng`).
       - State: `prev_active_cells: dict[str, set[str]]`, `emitted_info_cells: dict[str, set[str]]`, `recent_valid_counts: dict[str, list[int]]`, `last_processed_feed_ts: dict[str, str]`, `buffers: dict[str, dict[str, SystemSnapshotBuffer]]`.
       - Tự động `load_state()` nếu `state_path` tồn tại (có `.bak` fallback giống `StatefulStationProcessor`).
     - `save_state()` / `load_state()`: ghi atomic qua `.tmp` + `.bak` + `os.replace()`.
     - `ingest_vehicle_envelope(self, env_dict: dict, now_mono: Optional[float] = None) -> bool`:
       - Kiểm tra `record_type == "free_bike_status"` và `payload` là `dict`.
       - Bỏ qua nếu thiếu `lat` hoặc `lon`.
       - `vid = str(p.get("vehicle_id") or p.get("bike_id") or "")` — bỏ qua nếu rỗng.
       - `feed_ts = to_dt(p.get("feed_last_updated") or p.get("snapshot_ts") or env_dict.get("source_last_updated"))` — bỏ qua nếu `None`.
       - Nếu `last_processed_feed_ts.get(sys)` đã có và `feed_ts <= parse(last_processed_feed_ts[sys])`: bỏ qua (stale/dup).
       - Đưa vào `buffers[sys][feed_ts_iso].vehicles[vid] = p`, cập nhật `last_received_mono`.
     - `process_snapshot(self, system_id: str, feed_ts: datetime, vehicles: list[dict], source_version: str = "2.2", source_ttl: int = 60, ingest_ts: Optional[datetime] = None) -> tuple[list[StationStatusEnvelope], list[StationInfoEnvelope], dict]`:
       - Thực thi đúng pseudocode Mục 4.1 của `03_technical_specification.md`:
         1. Lọc bỏ xe `is_in_depot(lat, lon)`.
         2. **Anomaly guard**: nếu `len(kept) == 0` hoặc (`len(history) >= 3` và `median(history) > 0` và `len(kept) < min_count_ratio * median(history)`) → return `([], [], {"status": "aborted_anomaly", ...})`, **không** cập nhật `prev_active_cells`, `recent_valid_counts`, hay `last_processed_feed_ts`.
         3. Gom theo `h3_cell`: đếm `available`, `disabled`, `ebikes` (`vehicle_type in ("ebike", "electric_bike", "bicycle")`), `low_battery` (`is_low_battery_range`), `vtypes[vehicle_type]`.
         4. Sinh `StationStatusEnvelope` cho mọi ô `available > 0` và mọi ô thuộc `prev_active_cells[system_id]` nhưng không còn `available > 0` (phát `num_bikes_available=0`, `low_battery_count=0`, `low_battery_ratio=0.0`).
         5. Mọi bản ghi trạm ảo đặt: `station_id=make_virtual_station_id(system_id, cell)`, `h3_cell=cell`, `operator=get_operator(system_id)`, `is_virtual=True`, `last_reported=feed_ts`, `snapshot_ts=feed_ts`, `num_docks_available=None`, `num_docks_disabled=0`, `is_installed=True`, `is_renting=True`, `is_returning=False`, `extra={"district": district, "h3_resolution": H3_RESOLUTION}`.
         6. Sinh `StationInfoEnvelope` cho mỗi ô mới chưa có trong `emitted_info_cells[system_id]`: `name=f"[{district}] {op.title()} {cell}"`, `lat, lon = center_fn(cell)`, `capacity=None`, `operator=op`, `h3_cell=cell`, `is_virtual=True`.
         7. Cập nhật `prev_active_cells[system_id] = {c for c, b in buckets.items() if b.available > 0}` (ô vừa phát 0 đã bị gỡ để tránh spam).
         8. Cập nhật `emitted_info_cells[system_id] |= new_info_cells`.
         9. Append `len(kept)` vào `recent_valid_counts[system_id]` (giữ tối đa `history_size`).
         10. Cập nhật `last_processed_feed_ts[system_id] = feed_ts.isoformat()`.
     - `flush_ready(self, now_mono: float, quiet_s: float = 5.0, max_wait_s: float = 20.0, force: bool = False) -> tuple[list[StationStatusEnvelope], list[StationInfoEnvelope]]`:
       - Gom các buffer đến hạn (`force` hoặc `quiet_s` hoặc `max_wait_s`) và gọi `process_snapshot()`.
2. Tạo `speed/jobs/virtual_station_aggregator.py`:
   - CLI flags: `--kafka`, `--input-topic` (default `vehicle.status`), `--status-topic` (default `station.status`), `--info-topic` (default `station.info`), `--group-id` (default `gbfs-virtual-station-aggregator`), `--state` (default `checkpoints/virtual_station_state.json`), `--quiet-seconds` (5.0), `--max-wait-seconds` (20.0), `--min-count-ratio` (0.5), `--starting-offsets` (`earliest`/`latest`), `--jsonl-in`, `--jsonl-out-dir`.
   - Chế độ `--jsonl-in`: đọc file JSONL, ingest toàn bộ, `flush_ready(..., force=True)`, ghi `station.status.<sys>.jsonl` và `station.info.<sys>.jsonl` vào `--jsonl-out-dir`.
   - Chế độ Kafka: `enable.auto.commit=False`; mỗi lần `flush_ready()` trả record: produce `StationInfoEnvelope` trước, `StationStatusEnvelope` sau, `producer.flush(10)`, rồi mới `aggregator.save_state()` và `consumer.commit(asynchronous=False)`.
   - Bắt `SIGINT`/`SIGTERM` để flush và đóng sạch.
3. Tạo service definition `virtual-station-aggregator` trong `docker-compose.yml` (sao chép pattern từ `spark-speed`, mount `spark_checkpoints:/checkpoints`, `depends_on: kafka, kafka-init`).
4. Tạo `speed/tests/test_virtual_station_aggregator.py` test đầy đủ các trường hợp (unit + test offline trên `data/raw/raw.http_response.veo-nyc.jsonl` nếu file tồn tại).

### Interface Contracts
- Input: Kafka `vehicle.status` chứa `FreeBikeStatusEnvelope` v1.0.
- Output 1: Kafka `station.status` chứa `StationStatusEnvelope` v1.0, key = `<system_id>:<h3_cell>`, `num_docks_available = null`, `is_virtual = true`.
- Output 2: Kafka `station.info` chứa `StationInfoEnvelope` v1.0, key = `<system_id>:<h3_cell>`, `capacity = null`, `is_virtual = true`.
- State file JSON: keys `prev_active_cells`, `emitted_info_cells`, `recent_valid_counts`, `last_processed_feed_ts`.

### Expected Results
- Xe tự do được gom thành trạm ảo H3 res 8 ổn định, đúng quy tắc depot/khả dụng/pin yếu/ô 0 xe/anomaly guard.
- Không còn xe depot (38 xe trên bản `data/raw/raw.http_response.veo-nyc.jsonl`) lọt vào trạm ảo.

### Acceptance Criteria
- [ ] Tất cả trạm ảo có `station_id == f"{system_id}:{h3_cell}"`, `num_docks_available is None`, `is_virtual is True`, `last_reported == feed_last_updated`.
- [ ] Ô vừa hết xe phát đúng 1 bản ghi `num_bikes_available == 0`, không spam lặp ở chu kỳ kế tiếp.
- [ ] Snapshot sụt xuống `< 50%` median (sau ≥ 3 snapshot) hoặc rỗng → bị abort, phát `0` bản ghi, giữ nguyên state.
- [ ] Sau restart từ state JSON, `prev_active_cells` và `emitted_info_cells` được khôi phục đầy đủ.
- [ ] Xe trong bán kính 100 m quanh `(40.9056, -73.8346)` bị loại 100%.
- [ ] Unit test pass 100%.

### Testing Requirements
```bash
./venv/bin/python -m pytest speed/tests/test_virtual_station_aggregator.py -q
```
Test offline trên dữ liệu thật (nếu có): chạy normalize `data/raw/raw.http_response.veo-nyc.jsonl` rồi đưa qua `VirtualStationAggregator` và xác nhận 38 xe depot bị loại.

### Potential Risks
- **Thứ tự partition Kafka**: Các xe cùng 1 snapshot nằm rải trên 6 partition khác nhau → bắt buộc dùng `quiet_s=5.0` / `max_wait_s=20.0` trước khi flush snapshot.
- **Hai snapshot nối tiếp đến gần nhau**: Buffer khóa theo `(system_id, feed_ts_iso)` để không trộn 2 snapshot khác nhau.
- **Thiếu package `h3` trong Docker image**: Phải rebuild image `speed` sau khi `EXT-01` thêm `h3>=4.1,<5` vào `requirements.txt`.

### Completion Checklist
- [ ] Đã tạo `speed/lib/virtual_station.py`.
- [ ] Đã tạo `speed/jobs/virtual_station_aggregator.py`.
- [ ] Đã tạo và pass `speed/tests/test_virtual_station_aggregator.py`.
- [ ] Đã thêm service `virtual-station-aggregator` vào `docker-compose.yml` (nếu deploy Docker).
