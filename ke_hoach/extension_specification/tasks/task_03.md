### Task ID and Name
**EXT-03 (`ING-E2`) — Xử lý lỗi nguồn và giám sát số bản ghi, độ phủ, độ trễ từng hệ thống**

### Objective
Mở rộng `ingestion/monitoring.py` và tích hợp vào `ingestion/polling.py` để theo dõi số bản ghi, độ phủ, số lần lỗi/429 và độ trễ (`fetched_at - feed_last_updated`) theo **từng `system_id`** (bao gồm cả nguồn xe tự do `veo-nyc`, `veo-nyq`, `lime_new_york`), đồng thời hỗ trợ xuất báo cáo JSON phục vụ kiểm tra vận hành 24 giờ.

### Prerequisites
- `EXT-02` đã hoàn thành.

### Files to Modify
- `ingestion/monitoring.py`
- `ingestion/polling.py`
- `ingestion/tests/test_polling.py`

### Files to Create
- Không tạo file mới.

### Implementation Steps
1. Sửa `ingestion/monitoring.py`:
   - Mở rộng dataclass `SystemCoverage` (giữ nguyên mọi field/property cũ và keys trong `to_dict()` để test cũ pass) — thêm:
     - `feed_type: str = "station"` (`"station"` | `"vehicle"`)
     - `last_record_count: int = 0`
     - `last_latency_s: Optional[float] = None`
     - `max_latency_s: Optional[float] = None`
     - `error_count: int = 0`
     - `rate_limit_count: int = 0`
     - `last_error: Optional[str] = None`
     - `last_success_at: Optional[str] = None`
   - Bổ sung các field mới vào `SystemCoverage.to_dict()`.
   - Trong `StationCoverageTracker`:
     - Thêm `update_vehicles(self, system_id: str, count: int, feed_last_updated: Optional[Any] = None, fetched_at: Optional[datetime] = None) -> SystemCoverage`:
       - Đặt `feed_type = "vehicle"`, `last_record_count = count`, `last_updated = feed_last_updated`, `snapshots_seen += 1`.
       - Tính độ trễ `latency_s = max(0.0, (fetched_dt - last_updated_dt).total_seconds())` nếu parse được cả hai.
       - Cập nhật `last_latency_s`, `max_latency_s`, `last_success_at`.
     - Trong `update_status`: cập nhật thêm `feed_type = "station"`, `last_record_count = len(station_ids)`, `last_latency_s`/`max_latency_s` (nhận tham số optional `fetched_at: Optional[datetime] = None`), `last_success_at`.
     - Thêm `record_error(self, system_id: str, error_msg: str, is_rate_limit: bool = False) -> None`.
     - Thêm `format_table(self) -> str`: in bảng gọn từng `system_id` (loại feed, count, snapshots, latency_s, errors, 429s, last_success_at).
   - Cập nhật `EXPECTED_GBFS_FIELDS["free_bike_status"]` để hỗ trợ kiểm tra drift cho cả GBFS 2.x (`bike_id`) và 3.0 (`vehicle_id`) — cụ thể trong `detect_gbfs_schema_drift`, với `free_bike_status`, coi `bike_id` hoặc `vehicle_id` là hợp lệ nếu có ít nhất 1 trong hai.
2. Sửa `ingestion/polling.py`:
   - Gọi `COVERAGE_TRACKER.update_vehicles(...)` khi `task.feed_name == "free_bike_status"` thành công.
   - Truyền `fetched_at=datetime.now(timezone.utc)` vào `update_status` và `update_vehicles`.
   - Trong các nhánh `except RateLimitError`: gọi `COVERAGE_TRACKER.record_error(system_id, str(e), is_rate_limit=True)`.
   - Trong các nhánh `except (requests.RequestException, ValueError, KeyError)`: gọi `COVERAGE_TRACKER.record_error(system_id, str(e), is_rate_limit=False)`.
   - Thêm CLI flag `--coverage-report` (default `None`, ví dụ `out/source_coverage.json`) vào `main()`: nếu có truyền, xuất report sau `--once` và định kỳ mỗi 60 giây trong chế độ chạy liên tục (và 1 lần trong `finally`).
3. Cập nhật `ingestion/tests/test_polling.py`:
   - Test `update_vehicles` + `record_error` + `export_report` (kiểm tra đủ trường `last_record_count`, `last_latency_s`, `error_count`, `rate_limit_count`, `feed_type`).
   - Test `detect_gbfs_schema_drift` cho `free_bike_status` cả 2.x (`bike_id`) lẫn 3.0 (`vehicle_id`).
   - Test `run_feed_task` khi gặp 429 tăng `rate_limit_count`.

### Interface Contracts
- `StationCoverageTracker.export_report(path)` tạo JSON:
  ```json
  {
    "generated_at": "2026-12-23T01:00:00+00:00",
    "systems": {
      "lyft_nyc": { "feed_type": "station", "last_record_count": 2519, "coverage_pct": 99.92, "last_latency_s": 12.4, ... },
      "veo-nyc":  { "feed_type": "vehicle", "last_record_count": 1350, "last_latency_s": 3.2, "error_count": 0, ... }
    }
  }
  ```

### Expected Results
- Có báo cáo JSON độ phủ/số bản ghi/độ trễ/lỗi cho toàn bộ hệ thống (`lyft_nyc`, `veo-nyc`, `veo-nyq`, tùy chọn `lime_new_york`).
- Phát hiện ngay khi một nguồn bị giảm bản ghi, dừng cập nhật, 429, hoặc đổi schema GBFS.

### Acceptance Criteria
- [ ] `export_report` xuất đúng cả `station` (`lyft_nyc`) lẫn `vehicle` (`veo-nyc`, `veo-nyq`).
- [ ] Độ trễ `last_latency_s` không âm và được tính từ `fetched_at - feed_last_updated`.
- [ ] Lỗi 429 tăng `rate_limit_count`; lỗi mạng tăng `error_count`.
- [ ] Các test cũ trong `test_polling.py` (kể cả `test_station_coverage_tracker`) vẫn pass.

### Testing Requirements
```bash
./venv/bin/python -m pytest ingestion/tests/test_polling.py -q
```

### Potential Risks
- `StationCoverageTracker` được gọi từ nhiều thread worker trong `ThreadPoolExecutor` — nên thêm `self._lock = threading.Lock()` bảo vệ `_systems` khi đọc/ghi/export.
- Trường `last_updated` có thể là int POSIX hoặc chuỗi ISO; dùng `common.schemas.station_status.to_dt()` khi tính `latency_s`.

### Completion Checklist
- [ ] Đã mở rộng `ingestion/monitoring.py` (có thread lock).
- [ ] Đã tích hợp tracking + `--coverage-report` vào `ingestion/polling.py`.
- [ ] Đã bổ sung và pass unit test.
