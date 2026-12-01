-- What the maintenance team can offer right now: crews, spare parts, cranes.
-- An upsert table (latest row per resource), like the airline lab's hotel_inventory. The agent reads it
-- live through the Real-Time Context Engine, so a crew that becomes busy changes the plan at once.
-- as_of is when the row was reported: Lightning Tables keep every version, so readers take the newest.
CREATE TABLE IF NOT EXISTS `maintenance_resources` (
  `key` STRING NOT NULL,
  `resource_type` STRING COMMENT 'crew, part or crane',
  `site` STRING COMMENT 'NORTH, SOUTH or CENTRAL (the shared warehouse)',
  `available_units` INT COMMENT 'How many can be dispatched now (0 = none)',
  `lead_time_hours` INT COMMENT 'Hours until it can be on site',
  `unit_cost_eur` DOUBLE COMMENT 'Cost of using one unit, in euros',
  `as_of` TIMESTAMP(3) COMMENT 'When this row was reported',
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY (`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
