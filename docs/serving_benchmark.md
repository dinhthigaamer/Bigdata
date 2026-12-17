# Kết quả đo truy vấn Serving layer (SRV-T7)

Đo lúc 2026-12-17 05:49 UTC, ClickHouse 24.8.14.39, máy x86_64 8 nhân. Mỗi truy vấn chạy 15 lần sau 2 lần làm nóng, tắt query cache, thời gian tính cả vòng gửi nhận HTTP từ client.

Dữ liệu giả lập: 4,000 trạm, 7 ngày real-time (mỗi trạm một bản ghi mỗi 60 giây), 30 ngày batch theo giờ.

| Bảng | Số dòng |
|---|---:|
| `alerts_log` | 140,000 |
| `batch_watermark` | 3 |
| `dim_station` | 4,000 |
| `station_district` | 4,000 |
| `station_flow_batch` | 2,880,000 |
| `station_flow_hourly_rt` | 769,821 |
| `station_flow_rt` | 10,180,878 |
| `station_latest` | 4,000 |
| `station_status_rt` | 40,320,000 |

Mục tiêu: dưới 100 ms cho truy vấn dashboard.

| Truy vấn | Bản | p50 (ms) | p95 (ms) | Số dòng đọc | Đạt < 100 ms |
|---|---|---:|---:|---:|:---:|
| Real-time: lượt thuê theo trạm, top 20, 6 giờ (heatmap) (`rt_top20_heatmap_6h`) | gốc | 81.9 | 85.5 | 1,040,674 | ✅ |
| Real-time: top 10 trạm lệch thuê/trả, 6 giờ (`rt_top10_net_flow_6h`) | gốc | 65.3 | 81.4 | 718,459 | ✅ |
| Real-time: tổng thuê/trả theo giờ, 7 ngày (`rt_flow_hourly_7d`) | gốc | 449.5 | 462.7 | 11,569,473 | ❌ |
| Real-time: tổng thuê/trả theo giờ, 7 ngày (`rt_flow_hourly_7d`) | tối ưu | 19.8 | 22.8 | 769,821 | ✅ |
| Real-time: bản đồ trạng thái mới nhất kèm thông tin trạm (`rt_map_latest`) | gốc | 21.1 | 31.5 | 12,000 | ✅ |
| Giám sát: độ trễ ghi p50/p95 theo phút, 1 giờ (`mon_latency_p95_1h`) | gốc | 41.1 | 45.7 | 289,692 | ✅ |
| Giám sát: số trạm báo cáo mỗi phút theo hệ thống, 1 giờ (`mon_reporting_per_min_1h`) | gốc | 35.9 | 39.5 | 289,692 | ✅ |
| Query fusion: thuê theo giờ và nguồn (batch/realtime), 7 ngày (`fusion_hourly_7d`) | gốc | 126.5 | 146.6 | 1,431,906 | ❌ |
| Query fusion: thuê theo giờ và nguồn (batch/realtime), 30 ngày (`fusion_hourly_30d`) | gốc | 191.8 | 211.0 | 3,827,844 | ❌ |
| Query fusion: thuê/trả theo quận, 7 ngày (`fusion_by_district_7d`) | gốc | 132.3 | 154.1 | 1,439,906 | ❌ |
| Batch: chỉ số nghẽn theo quận, 7 ngày (`batch_congestion_district_7d`) | gốc | 60.6 | 75.0 | 721,438 | ✅ |
| Batch: chỉ số nghẽn theo quận, 7 ngày (`batch_congestion_district_7d`) | tối ưu | 63.0 | 69.1 | 721,438 | ✅ |
| Batch: chỉ số nghẽn theo quận, 30 ngày (`batch_congestion_district_30d`) | gốc | 172.2 | 198.9 | 3,117,376 | ❌ |
| Batch: chỉ số nghẽn theo quận, 30 ngày (`batch_congestion_district_30d`) | tối ưu | 124.9 | 131.1 | 3,117,376 | ❌ |
| Cảnh báo: 100 cảnh báo mới nhất, 6 giờ (`alerts_recent_6h`) | gốc | 5.8 | 7.0 | 17,120 | ✅ |

Tổng thời gian chạy script: 27 giây.
