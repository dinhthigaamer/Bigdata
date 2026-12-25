ALTER TABLE bigdata.dim_station
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0;

ALTER TABLE bigdata.station_latest
    MODIFY COLUMN num_docks_available Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_count Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS low_battery_ratio Nullable(Float32) DEFAULT NULL;

ALTER TABLE bigdata.station_status_rt
    MODIFY COLUMN num_docks_available Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_count Nullable(UInt16) DEFAULT NULL,
    ADD COLUMN IF NOT EXISTS low_battery_ratio Nullable(Float32) DEFAULT NULL;

ALTER TABLE bigdata.station_flow_batch
    ADD COLUMN IF NOT EXISTS operator LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS h3_cell Nullable(String),
    ADD COLUMN IF NOT EXISTS is_virtual UInt8 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_count Float32 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS low_battery_ratio Float32 DEFAULT 0;
