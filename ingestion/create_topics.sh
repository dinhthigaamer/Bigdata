#!/bin/bash
set -euo pipefail

KT=/opt/kafka/bin/kafka-topics.sh
BS="${BOOTSTRAP_SERVER:-kafka:29092}"
DAY=86400000
WEEK=$((7 * DAY))
MONTH=$((30 * DAY))

# create_topic <name> <partitions> <extra --config args...>
create_topic() {
  local name="$1" partitions="$2"; shift 2
  "$KT" --bootstrap-server "$BS" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 "$@"
}

echo ">> Tạo topics..."

# Snapshot trạng thái trạm: tần suất cao, giữ 7 ngày
create_topic station.status 6 \
  --config retention.ms=$WEEK --config cleanup.policy=delete

# Trạng thái xe (free-floating vehicles): tần suất cao, giữ 7 ngày
create_topic vehicle.status 6 \
  --config retention.ms=$WEEK --config cleanup.policy=delete

# Thông tin tĩnh của trạm: compact, mỗi station_id giữ bản mới nhất
create_topic station.info 3 \
  --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 \
  --config segment.ms=$DAY

# Thời tiết: khối lượng thấp, giữ 7 ngày
create_topic weather 3 \
  --config retention.ms=$WEEK --config cleanup.policy=delete

# Dead-letter queue: message lỗi, giữ 30 ngày để điều tra
create_topic dlq 1 \
  --config retention.ms=$MONTH --config cleanup.policy=delete

# Envelope v1.0 topics dùng bởi ingestion/polling.py trên nhánh main
create_topic gbfs.station_status 6 \
  --config retention.ms=$WEEK --config cleanup.policy=delete

create_topic gbfs.station_information 3 \
  --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 \
  --config segment.ms=$DAY

create_topic weather.open_meteo 3 \
  --config retention.ms=$WEEK --config cleanup.policy=delete

create_topic ingestion.dlq 1 \
  --config retention.ms=$MONTH --config cleanup.policy=delete

create_topic raw.http_response 3 \
  --config retention.ms=$WEEK --config cleanup.policy=delete

echo ">> Danh sách topics:"
"$KT" --bootstrap-server "$BS" --list
echo ">> Hoàn tất."