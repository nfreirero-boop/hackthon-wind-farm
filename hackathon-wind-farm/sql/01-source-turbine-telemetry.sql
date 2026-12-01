-- Live sensor feed: one reading per turbine every 2 s, produced by turbine_sim.py.
-- Same shape as the lab's car_telemetry (append, Avro, watermark on event_time).
CREATE TABLE IF NOT EXISTS `turbine_telemetry` (
  `turbine_id` STRING COMMENT 'Turbine identifier, WT-01 to WT-12',
  `site` STRING COMMENT 'NORTH or SOUTH half of the wind farm',
  `wind_speed_ms` DOUBLE COMMENT 'Wind speed at hub height in m/s',
  `rotor_rpm` DOUBLE COMMENT 'Rotor speed in rpm',
  `power_kw` DOUBLE COMMENT 'Active power in kW (rated 3000)',
  `gearbox_oil_temp_c` DOUBLE COMMENT 'Gearbox oil temperature in Celsius',
  `vibration_mm_s` DOUBLE COMMENT 'Gearbox bearing vibration velocity in mm/s',
  `nacelle_temp_c` DOUBLE COMMENT 'Nacelle air temperature in Celsius',
  `event_time` TIMESTAMP(3) COMMENT 'Sensor reading timestamp',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.cleanup-policy' = 'delete',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'kafka.retention.time' = '1 day',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
