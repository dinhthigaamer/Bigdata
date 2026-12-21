# Kết quả đo và tối ưu Batch Layer (BAT-T7)

Đo lúc 2026-12-21 16:06 UTC, Python 3.14.2, Windows-11-10.0.26300-SP0, 12 CPU, backend `local`.

Dữ liệu chạy thử: 3 ngày liên tiếp (`2026-11-08` → `2026-11-10`), 300 trạm, chu kỳ 5 phút (tổng 259,200 dòng `station_status`, 900 dòng `station_information`, 288 dòng `weather`).

## 1. Tối ưu kích thước file và gộp partition Bronze (`compact_bronze_day`)

| Chỉ số | Trước gộp | Sau gộp |
|---|---:|---:|
| Tổng số file Parquet Bronze (`station_status`) | 288 | 72 |
| Dung lượng Bronze (`station_status`, Snappy) | 13.22 MB | 11.69 MB |
| Thời gian `bronze_to_silver` ngày đầu | 4.824s | 3.006s |

Thời gian chạy `compact_bronze_day` cho 3 ngày: **3.939s** (`row_group_size = 128,000`, nén Snappy).

## 2. Thời gian chạy toàn bộ DAG trên dữ liệu tích lũy

| Bước trong DAG | Thời gian (s) | Số dòng xử lý/ghi | Số file đầu ra | Dung lượng (MB) |
|---|---:|---:|---:|---:|
| `bronze_to_silver (all datasets)` | 9.607 | 251,964 | 3 | 0.41 |
| `data_quality (3 ngày)` | 7.804 | 259,200 | 3 | 0.01 |
| `silver_to_gold (hourly + profile)` | 0.860 | 21,600 | 3 | 0.21 |
| `forecast_features (5-min grid)` | 10.267 | 250,776 | 3 | 1.38 |
| `gold_to_clickhouse (--dry-run)` | 0.452 | 21,600 | 0 | 0.00 |

- **Tổng thời gian toàn DAG (3 ngày):** **28.990s**
- **RAM peak (đo riêng 1 ngày `2026-11-09` bằng `tracemalloc`):** **92.8 MB**

## 3. Kiểm chứng chạy lại Idempotent

Chạy lại toàn bộ DAG cho ngày `2026-11-09` lần 1 và lần 2, đối chiếu số dòng, số file, số khóa trùng và tổng `rentals`/`returns`/`net_flow`:

- **Idempotent (Lần 1 == Lần 2):** **ĐẠT**
- **Không có khóa trùng (`duplicates == 0`):** **ĐẠT**

| Bảng | Số dòng | Số file | Số khóa trùng |
|---|---:|---:|---:|
| `silver_station_status` | 83,592 | 1 | 0 |
| `silver_station_information` | 300 | 1 | 0 |
| `silver_weather` | 96 | 1 | 0 |
| `gold_station_hourly` | 7,200 | 1 | 0 |
| `gold_station_profile_24h` | 300 | 1 | 0 |
| `gold_forecast_features` | 83,592 | 1 | 0 |

Mốc T (`gold_to_clickhouse --dry-run`): `2026-11-10T00:00:00+00:00` (7,200 dòng `station_flow_batch`).
