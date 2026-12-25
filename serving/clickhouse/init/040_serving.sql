-- Bảng và view riêng của Serving layer (SRV-T2, SRV-T5, SRV-T6, SRV-T7).
-- Lưu ý: apply_ddl tách câu lệnh theo dấu chấm phẩy, nên không viết dấu đó trong chú thích.

-- SRV-T2: quận của từng trạm. Tách khỏi dim_station vì Speed (info_stream) cũng ghi dim_station
-- và bản ghi mới của Speed không có quận, sẽ ghi đè mất nếu để chung bảng.
CREATE TABLE IF NOT EXISTS bigdata.station_district
(
    system_id   LowCardinality(String),
    station_id  String,
    district    LowCardinality(String),
    method      LowCardinality(String)  DEFAULT 'coords',
    updated_at  DateTime64(3, 'UTC')    DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (system_id, station_id);

-- Thông tin trạm mới nhất kèm quận, dùng cho dashboard.
CREATE OR REPLACE VIEW bigdata.v_dim_station AS
SELECT
    s.system_id                                  AS system_id,
    s.station_id                                 AS station_id,
    s.name                                       AS name,
    s.lat                                        AS lat,
    s.lon                                        AS lon,
    s.capacity                                   AS capacity,
    s.region_id                                  AS region_id,
    multiIf(
        s.operator != '', s.operator,
        s.system_id = 'lyft_nyc', 'citibike',
        startsWith(s.system_id, 'veo-'), 'veo',
        s.system_id = 'lime_new_york', 'lime',
        s.system_id = 'bird-new-york', 'bird',
        s.system_id
    )                                           AS operator,
    s.h3_cell                                    AS h3_cell,
    s.is_virtual                                 AS is_virtual,
    if(ifNull(d.district, '') = '', 'Không rõ', ifNull(d.district, 'Không rõ')) AS district
FROM
(
    SELECT system_id, station_id, name, lat, lon, capacity, region_id, operator, h3_cell, is_virtual
    FROM bigdata.dim_station FINAL
) AS s
LEFT JOIN
(
    SELECT system_id, station_id, district
    FROM bigdata.station_district FINAL
) AS d USING (system_id, station_id);

-- SRV-T5: chỉ số giám sát pipeline (Kafka offset và lag, chỉ số chu kỳ của Speed, kết quả đo truy vấn).
-- Ghi bởi serving/monitoring/metrics_exporter.py và serving/benchmark/bench_queries.py.
CREATE TABLE IF NOT EXISTS bigdata.pipeline_metrics
(
    ts      DateTime64(3, 'UTC'),
    source  LowCardinality(String),
    metric  LowCardinality(String),
    label   String   DEFAULT '',
    value   Float64
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (source, metric, label, ts)
TTL toDateTime(ts) + INTERVAL 30 DAY DELETE;

-- SRV-T7: tổng hợp station_flow_rt theo giờ bằng materialized view để dashboard không phải quét
-- bảng chi tiết. Giờ tính theo window_end (thời điểm sự kiện), cùng cách Batch tính hour_utc.
-- MV cộng dồn mọi lần insert: nếu Speed ghi lặp một bản ghi thì số ở đây cũng lặp,
-- nên Query fusion bên dưới vẫn đọc station_flow_rt FINAL cho phần sau mốc T.
CREATE TABLE IF NOT EXISTS bigdata.station_flow_hourly_rt
(
    system_id   LowCardinality(String),
    station_id  String,
    hour_ts     DateTime('UTC'),
    bikes_in    SimpleAggregateFunction(sum, UInt64),
    bikes_out   SimpleAggregateFunction(sum, UInt64),
    net_flow    SimpleAggregateFunction(sum, Int64),
    events      SimpleAggregateFunction(sum, UInt64),
    avg_bikes   AggregateFunction(avg, Float32)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(hour_ts)
ORDER BY (system_id, station_id, hour_ts)
TTL hour_ts + INTERVAL 90 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS bigdata.mv_station_flow_hourly_rt
TO bigdata.station_flow_hourly_rt AS
SELECT
    system_id,
    station_id,
    toStartOfHour(toDateTime(window_end, 'UTC'))  AS hour_ts,
    sum(toUInt64(bikes_in))                       AS bikes_in,
    sum(toUInt64(bikes_out))                      AS bikes_out,
    sum(toInt64(net_flow))                        AS net_flow,
    count()                                       AS events,
    avgState(avg_bikes)                           AS avg_bikes
FROM bigdata.station_flow_rt
GROUP BY system_id, station_id, hour_ts;

-- SRV-T6: mốc T mới nhất của Batch view theo từng hệ thống.
CREATE OR REPLACE VIEW bigdata.v_batch_watermark AS
SELECT
    bw.system_id                            AS system_id,
    argMax(bw.watermark_ts, bw.updated_at)  AS watermark_ts,
    argMax(bw.status, bw.updated_at)        AS last_status,
    max(bw.updated_at)                      AS last_updated_at
FROM bigdata.batch_watermark AS bw
WHERE bw.job_name = 'station_flow_batch' AND bw.system_id != ''
GROUP BY system_id;

-- SRV-T6: Query fusion (view có tham số). Trước mốc T lấy Batch view (chính xác, tính lại hằng ngày),
-- từ mốc T đến hiện tại lấy Real-time view của Speed gộp theo giờ. Hệ thống chưa có mốc T thì chỉ có
-- phần real-time (LEFT JOIN trả mốc 1970). Tham số t_from, t_to được đẩy xuống cả hai nhánh để
-- ClickHouse chỉ đọc khoảng thời gian cần (nhanh gấp khoảng 2 lần so với view thường, xem docs/serving_benchmark.md).
--   SELECT * FROM bigdata.v_station_flow_hourly(t_from = '2026-12-01 00:00:00', t_to = '2026-12-08 00:00:00')
--   Trong Grafana: FROM bigdata.v_station_flow_hourly(t_from = $__fromTime, t_to = $__toTime)
CREATE OR REPLACE VIEW bigdata.v_station_flow_hourly AS
SELECT
    b.system_id                  AS system_id,
    b.station_id                 AS station_id,
    b.hour_ts                    AS hour_ts,
    toUInt64(b.bikes_in)         AS bikes_in,
    toUInt64(b.bikes_out)        AS bikes_out,
    toInt64(b.net_flow)          AS net_flow,
    toFloat64(b.avg_bikes)       AS avg_bikes,
    toUInt16(b.empty_minutes)    AS empty_minutes,
    toUInt16(b.full_minutes)     AS full_minutes,
    b.operator                   AS operator,
    b.h3_cell                    AS h3_cell,
    b.is_virtual                 AS is_virtual,
    toFloat64(b.low_battery_count) AS low_battery_count,
    toFloat64(b.low_battery_ratio) AS low_battery_ratio,
    'batch'                      AS source
FROM
(
    SELECT system_id, station_id, hour_ts, bikes_in, bikes_out, net_flow,
           avg_bikes, empty_minutes, full_minutes,
           operator, h3_cell, is_virtual, low_battery_count, low_battery_ratio
    FROM bigdata.station_flow_batch FINAL
    WHERE hour_ts >= toStartOfHour({t_from:DateTime}) AND hour_ts < {t_to:DateTime}
) AS b
INNER JOIN bigdata.v_batch_watermark AS w USING (system_id)
WHERE b.hour_ts < w.watermark_ts

UNION ALL

SELECT
    r.system_id                  AS system_id,
    r.station_id                 AS station_id,
    r.hour_ts                    AS hour_ts,
    sum(toUInt64(r.bikes_in))    AS bikes_in,
    sum(toUInt64(r.bikes_out))   AS bikes_out,
    sum(toInt64(r.net_flow))     AS net_flow,
    avg(toFloat64(r.avg_bikes))  AS avg_bikes,
    toUInt16(0)                  AS empty_minutes,
    toUInt16(0)                  AS full_minutes,
    multiIf(
        any(d.operator) != '', any(d.operator),
        r.system_id = 'lyft_nyc', 'citibike',
        startsWith(r.system_id, 'veo-'), 'veo',
        r.system_id = 'lime_new_york', 'lime',
        r.system_id
    )                            AS operator,
    any(d.h3_cell)               AS h3_cell,
    max(d.is_virtual)            AS is_virtual,
    toFloat64(0)                 AS low_battery_count,
    toFloat64(0)                 AS low_battery_ratio,
    'realtime'                   AS source
FROM
(
    SELECT system_id, station_id,
           toStartOfHour(toDateTime(window_end, 'UTC')) AS hour_ts,
           bikes_in, bikes_out, net_flow, avg_bikes
    FROM bigdata.station_flow_rt FINAL
    WHERE window_start >= greatest(toDateTime64(toStartOfHour({t_from:DateTime}), 3, 'UTC'),
                                   (SELECT min(watermark_ts) FROM bigdata.v_batch_watermark)) - INTERVAL 1 HOUR
      AND window_start < {t_to:DateTime}
) AS r
LEFT JOIN bigdata.v_batch_watermark AS w USING (system_id)
LEFT JOIN bigdata.v_dim_station AS d USING (system_id, station_id)
WHERE r.hour_ts >= w.watermark_ts
  AND r.hour_ts >= toStartOfHour({t_from:DateTime})
  AND r.hour_ts < {t_to:DateTime}
GROUP BY r.system_id, r.station_id, r.hour_ts
