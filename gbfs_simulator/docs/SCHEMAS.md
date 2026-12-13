# Schema message Kafka (v1.0)

JSON Schema (draft 2020-12) nằm trong `schemas/`; `additionalProperties: false` nên field lạ bị từ chối.
Mọi message đều đi qua `Publisher`: thêm metadata, validate, nếu sai thì chuyển sang topic `dlq`.

## Topic

| Topic | Key | Partitions | Retention | Schema | Event time | Nội dung |
|---|---|---|---|---|---|---|
| `station.info` | `station_id` | 1 | compact | `schemas/station_info.v1.json` | - | GBFS `station_information`, phát khi khởi động |
| `station.status` | `station_id` | 3 | 1 ngày | `schemas/station_status.v1.json` | `last_reported` | GBFS `station_status` |
| `vehicle.status` | `vehicle_id` | 3 | 1 ngày | `schemas/vehicle_status.v1.json` | `last_reported` | GBFS `free_bike_status` (2.x) / `vehicle_status` (3.0) |
| `weather` | `"lat,lon"` | 1 | 7 ngày | `schemas/weather.v1.json` | `time` (GMT) | Open-Meteo `minutely_15`, 1 bản ghi/message |
| `dlq` | key gốc | 1 | 14 ngày | `schemas/dlq.v1.json` | `failed_at` | message lỗi |

Key theo thực thể giúp mọi bản tin của một trạm vào cùng partition, giữ đúng thứ tự trong partition.

## Metadata chung (mọi topic trừ dlq)

| Field | Ý nghĩa |
|---|---|
| `schema_version` | luôn là `"1.0"`; đổi schema phá vỡ tương thích thì tăng phiên bản |
| `system_id` | định danh hệ thống (`sim_bikeshare` hoặc `system_id` của feed thật) |
| `source` | `sim` (simulator) hoặc `gbfs` (prototype gọi feed thật) |
| `ingested_at` | epoch giây theo đồng hồ producer. Simulator dùng **đồng hồ mô phỏng**, nên `ingested_at - last_reported` chính là độ trễ (bản tin gửi dồn sau mất kết nối sẽ lớn); prototype dùng giờ thật |

## Chuẩn hoá từ GBFS thật

- `bike_id` (2.x) -> `vehicle_id`; `last_reported`/`last_updated` dạng RFC 3339 (3.0) -> epoch giây.
- `free_bike_status` 2.x không có `last_reported`: dùng `last_updated` của feed.
- Cờ 0/1 (GBFS 1.x) -> boolean; `name`/`short_name` dạng mảng (3.0) -> chuỗi đầu tiên.
- Field ngoài schema (ví dụ `vehicle_types_available`) bị bỏ khi chuẩn hoá.

## Ví dụ

### station.info
Key: `st_0000`

```json
{
  "schema_version": "1.0",
  "system_id": "sim_bikeshare",
  "source": "sim",
  "ingested_at": 1796119200,
  "station_id": "st_0000",
  "name": "Station 0000 (residential)",
  "lat": 40.670579,
  "lon": -73.901173,
  "capacity": 33,
  "region_id": "residential"
}
```

### station.status
Key: `st_0034`

```json
{
  "schema_version": "1.0",
  "system_id": "sim_bikeshare",
  "source": "sim",
  "ingested_at": 1796119215,
  "station_id": "st_0034",
  "num_bikes_available": 27,
  "num_bikes_disabled": 2,
  "num_docks_available": 6,
  "num_docks_disabled": 0,
  "is_installed": true,
  "is_renting": true,
  "is_returning": true,
  "last_reported": 1796119215
}
```

### vehicle.status
Key: `veh_0138`

```json
{
  "schema_version": "1.0",
  "system_id": "sim_bikeshare",
  "source": "sim",
  "ingested_at": 1796119215,
  "vehicle_id": "veh_0138",
  "lat": 40.713863,
  "lon": -74.003514,
  "is_reserved": false,
  "is_disabled": false,
  "vehicle_type_id": "ebike",
  "current_range_meters": 53494,
  "last_reported": 1796119215
}
```

### weather
Key: `40.710,-73.993`

```json
{
  "schema_version": "1.0",
  "system_id": "sim_bikeshare",
  "source": "sim",
  "ingested_at": 1796119215,
  "latitude": 40.710335,
  "longitude": -73.99308,
  "time": "2026-12-01T10:00",
  "interval": 900,
  "temperature_2m": 8.0,
  "relative_humidity_2m": 73,
  "precipitation": 0.0,
  "rain": 0.0,
  "snowfall": 0.0,
  "wind_speed_10m": 8.2,
  "wind_direction_10m": 249,
  "wind_gusts_10m": 20.3,
  "visibility": 12100.0,
  "weather_code": 0
}
```

### dlq
`error_type` là `schema_validation` (sai schema), `parse_error` (thiếu field/sai kiểu cơ bản khi chuẩn hoá) hoặc `fetch_error` (không gọi được feed). `payload` là JSON gốc dạng chuỗi để có thể phát lại sau khi sửa.

Key: `st_0001`

```json
{
  "schema_version": "1.0",
  "system_id": "sim_bikeshare",
  "source": "sim",
  "original_topic": "station.status",
  "error_type": "schema_validation",
  "error_message": "$.num_bikes_available: -999 is less than the minimum of 0",
  "key": "st_0001",
  "payload": "{\"schema_version\": \"1.0\", \"system_id\": \"sim_bikeshare\", \"source\": \"sim\", \"ingested_at\": 1796119215, \"station_id\": \"st_0034\", \"num_bikes_available\": -999, \"num_bikes_disabled\": 2, \"num_docks_available\": 6, \"num_docks_disabled\": 0, \"is_installed\": true, \"is_renting\": true, \"is_returning\": true, \"last_reported\": 1796119215}",
  "failed_at": 1700000000
}
```
