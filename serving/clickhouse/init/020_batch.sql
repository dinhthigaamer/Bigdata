CREATE TABLE IF NOT EXISTS bigdata.station_flow_batch
(
    system_id        LowCardinality(String),
    station_id       String,
    hour_ts          DateTime('UTC'),
    bikes_in         UInt32,
    bikes_out        UInt32,
    net_flow         Int32,
    avg_bikes        Float32,
    min_bikes        UInt16,
    max_bikes        UInt16,
    empty_minutes    UInt16 DEFAULT 0,
    full_minutes     UInt16 DEFAULT 0,
    operator         LowCardinality(String) DEFAULT '',
    h3_cell          Nullable(String),
    is_virtual       UInt8 DEFAULT 0,
    low_battery_count Float32 DEFAULT 0,
    low_battery_ratio Float32 DEFAULT 0,
    computed_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(hour_ts)
ORDER BY (system_id, station_id, hour_ts);

CREATE TABLE IF NOT EXISTS bigdata.batch_watermark
(
    job_name       String,
    system_id      LowCardinality(String) DEFAULT '',
    watermark_ts   DateTime64(3, 'UTC'),
    last_run_id    String DEFAULT '',
    status         LowCardinality(String) DEFAULT 'OK',
    rows_processed UInt64 DEFAULT 0,
    updated_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (job_name, system_id);

CREATE TABLE IF NOT EXISTS bigdata.forecast_features_batch
(
    system_id              LowCardinality(String),
    station_id             String,
    location_id            LowCardinality(String) DEFAULT '',
    event_date             Date,
    feature_ts             DateTime64(3, 'UTC'),
    bikes_available        Float64,
    docks_available        Nullable(Float64),
    ebikes_available       Nullable(Float64),
    capacity               Nullable(Float64),
    occupancy_rate         Nullable(Float64),
    lag_5m_bikes           Nullable(Float64),
    lag_15m_bikes          Nullable(Float64),
    lag_30m_bikes          Nullable(Float64),
    lag_60m_bikes          Nullable(Float64),
    delta_15m_bikes        Nullable(Float64),
    delta_30m_bikes        Nullable(Float64),
    rolling_mean_30m_bikes Nullable(Float64),
    hour_utc               UInt8,
    minute_utc             UInt8,
    day_of_week            UInt8,
    is_weekend             UInt8,
    sin_hour               Float64,
    cos_hour               Float64,
    temperature_2m         Nullable(Float64),
    relative_humidity_2m   Nullable(Float64),
    precipitation          Nullable(Float64),
    wind_speed_10m         Nullable(Float64),
    weather_code           Nullable(Float64),
    label_bikes_15m        Nullable(Float64),
    label_bikes_30m        Nullable(Float64),
    label_bikes_60m        Nullable(Float64),
    computed_at            DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(feature_ts)
ORDER BY (system_id, station_id, feature_ts);
